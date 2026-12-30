/*!
 * `ALTER TABLE` of the columns and settings of a table of an engine with
 * [`Capability::Mutations`](crate::Capability::Mutations), as the engine validates it: the
 * commands of one batch run in order over a working copy of the table's stored `CREATE TABLE`, each
 * seeing what the ones before it left, and the whole batch is then one change of the catalog or
 * none.
 *
 * [`apply_commands`] is the pure part: it takes the stored text and gives the new text and what
 * it changes in the parts ([`ColumnChange`]); the catalog binds the result and writes it.
 */

use std::collections::HashSet;

use coordinator_sql::{
    AlterCommand, ColumnConstraintKind, ColumnDef, ColumnPosition, CreateTable, CreateTableBody,
    IndexedColumnTarget, Layout, Statement, TableConstraintKind, TtlAction, format_alter_command,
    format_column_def, format_create_table, format_expr, parse,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, split_nested_name};

use crate::alter_rewrite;
use crate::atomic::ColumnTypes;
use crate::drop_checks::expr_references_column;

/** What a change of a table's columns asks of the parts that hold the columns. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChange {
    /** Discard summaries of this generation when the catalog operation commits. */
    DropIndex(u128),
    /** Build a replacement index after its input columns have been converted. */
    BuildIndex(u128),
    /** The column's files go. */
    Drop(String),
    /** The column's files change names. */
    Rename {
        /** The old name. */
        from: String,
        /** The new name. */
        to: String,
    },
    /** The column's values are converted. */
    Modify {
        /** The column. */
        name: String,
        /** The new type. */
        ty: DataType,
    },
}

/** The result of [`apply_commands`]. */
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AppliedCommands {
    /** The new stored `CREATE TABLE`. */
    pub sql: String,
    /** What the parts have to do, in order. */
    pub changes: Vec<ColumnChange>,
    /** The text of each command that gives a change, as `system.table_changes` shows it. */
    pub texts: Vec<String>,
    /** Whether a `MODIFY SETTING` ran. */
    pub settings_changed: bool,
    /** Whether a column changed in the definition, a plain `ADD COLUMN` among them. */
    pub columns_changed: bool,
}

/**
 * Parse a text this module wrote or the catalog stored into its one `CREATE TABLE`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when it does not parse or is another statement.
 */
fn parse_create(sql: &str) -> Result<CreateTable> {
    let ast = parse(sql).map_err(|e| {
        Error::internal(format!(
            "ALTER TABLE produced sql that does not parse: {}",
            e.message()
        ))
    })?;
    match ast.statements.into_iter().next() {
        Some(Statement::CreateTable(create)) => Ok(*create),
        _ => Err(Error::internal(format!(
            "ALTER TABLE produced sql that is not a CREATE TABLE: {sql:?}"
        ))),
    }
}

/** The column definitions of `create`. */
fn columns_of(create: &CreateTable) -> Result<&[ColumnDef]> {
    match &create.body {
        CreateTableBody::Columns { columns, .. } => Ok(columns),
        CreateTableBody::AsSelect(_) => {
            Err(Error::internal("a stored CREATE TABLE has no column list"))
        }
    }
}

/** The position of column `name` in `columns`. */
fn find(columns: &[ColumnDef], name: &str) -> Option<usize> {
    columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(name))
}

/** Whether a set of names written by the batch holds `name`. */
fn holds(set: &HashSet<String>, name: &str) -> bool {
    set.contains(&name.to_ascii_lowercase())
}

/**
 * The expressions of a column's constraints that read other columns: its `DEFAULT` or its
 * generation expression. A `DEFAULT` of one literal value reads none.
 */
fn computed_expr(column: &ColumnDef) -> Option<&coordinator_sql::Expr> {
    column
        .constraints
        .iter()
        .find_map(|constraint| match &constraint.kind {
            ColumnConstraintKind::Default(coordinator_sql::DefaultValue::Expr { expr, .. }) => {
                Some(&**expr)
            }
            ColumnConstraintKind::Generated { expr, .. } => Some(expr),
            _ => None,
        })
}

/**
 * Refuse a `DROP COLUMN` of `name` when something left in `create` reads it.
 *
 * # Errors
 *
 * * `DEPENDENT_OBJECTS_EXIST` - a `DEFAULT` or a generation expression of another column reads it.
 * * `UNKNOWN_COLUMN` - a `CHECK` reads it, as the engine reports a constraint it cannot resolve.
 */
fn check_drop(
    create: &CreateTable,
    owner: &str,
    types: &ColumnTypes<'_>,
    name: &str,
) -> Result<()> {
    let CreateTableBody::Columns {
        columns,
        constraints,
        ..
    } = &create.body
    else {
        return Err(Error::internal("a stored CREATE TABLE has no column list"));
    };
    let missing = |label: Option<&str>, expr: &coordinator_sql::Expr| {
        Error::new(
            ErrorCode::UnknownColumn,
            format!(
                "Missing columns: '{name}' while processing: '{} CHECK {}', required columns: '{name}'",
                label.unwrap_or(""),
                format_expr(expr)
            ),
        )
    };
    for column in columns {
        if !column.name.eq_ignore_ascii_case(name)
            && computed_expr(column).is_some_and(|expr| expr_references_column(expr, name))
        {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot drop column `{name}`, because column `{}` depends on it.",
                    column.name
                ),
            ));
        }
    }
    if constraints
        .iter()
        .any(|constraint| matches!(constraint.kind, TableConstraintKind::Index(_)))
    {
        let mut checked = create.clone();
        checked.name.name = owner.to_owned();
        let table = crate::table_def_from_ast(&checked, types.inference)?;
        if let Some(index) = table.skipping_indexes().iter().find(|index| {
            index
                .dependencies
                .iter()
                .chain(&index.aliases)
                .any(|&i| table.columns[i].name.eq_ignore_ascii_case(name))
        }) {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot drop column {name} because index {} depends on it",
                    index.name
                ),
            ));
        }
    }
    for constraint in constraints {
        if let TableConstraintKind::Projection(projection) = &constraint.kind
            && projection
                .keys
                .iter()
                .chain(
                    projection
                        .aggregates
                        .iter()
                        .filter_map(|(_, name)| name.as_ref()),
                )
                .any(|column| column.eq_ignore_ascii_case(name))
        {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot drop column {name} because projection {} depends on it",
                    projection.name
                ),
            ));
        }
        if let TableConstraintKind::Check(expr) = &constraint.kind
            && expr_references_column(expr, name)
        {
            return Err(missing(constraint.name.as_deref(), expr));
        }
    }
    for column in columns {
        if column.name.eq_ignore_ascii_case(name) {
            continue;
        }
        for constraint in &column.constraints {
            if let ColumnConstraintKind::Ttl(expr) = &constraint.kind
                && expr_references_column(expr, name)
            {
                return Err(Error::new(
                    ErrorCode::DependentObjectsExist,
                    format!(
                        "Cannot drop column `{name}`, because TTL of column `{}` depends on it.",
                        column.name
                    ),
                ));
            }
        }
    }
    if let Some(storage) = &create.storage {
        for rule in &storage.ttl {
            let mut depends = expr_references_column(&rule.expr, name);
            match &rule.action {
                TtlAction::Delete { predicate } => {
                    depends |= predicate
                        .as_ref()
                        .is_some_and(|expr| expr_references_column(expr, name));
                }
                TtlAction::Rollup { group_by, set } => {
                    depends |= group_by
                        .iter()
                        .any(|expr| expr_references_column(expr, name));
                    depends |= set.iter().any(|(target, expr)| {
                        target.eq_ignore_ascii_case(name) || expr_references_column(expr, name)
                    });
                }
                TtlAction::MoveDisk(_) | TtlAction::MoveVolume(_) | TtlAction::Recompress(_) => {}
            }
            if depends {
                return Err(Error::new(
                    ErrorCode::DependentObjectsExist,
                    format!("Cannot drop column `{name}`, because table TTL depends on it."),
                ));
            }
        }
        if storage.partition_by.as_ref().is_some_and(|key| {
            key.items()
                .iter()
                .any(|expr| expr_references_column(expr, name))
        }) {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!("Cannot drop column `{name}`, because PARTITION BY depends on it."),
            ));
        }
        if storage
            .sample_by
            .as_ref()
            .is_some_and(|expr| expr_references_column(expr, name))
        {
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!("Cannot drop column `{name}`, because SAMPLE BY depends on it."),
            ));
        }
    }
    Ok(())
}

/**
 * `new` over `old` for `MODIFY COLUMN`: what `new` gives replaces what `old` has, and what it
 * leaves out stays, so `MODIFY COLUMN c String` keeps the column's `DEFAULT`. A new type replaces
 * the old `NULL` or `NOT NULL` modifier as well, since the type then says it all.
 */
fn merged_column(old: &ColumnDef, new: &ColumnDef) -> ColumnDef {
    let computes = |kind: &ColumnConstraintKind| {
        matches!(
            kind,
            ColumnConstraintKind::Default(_) | ColumnConstraintKind::Generated { .. }
        )
    };
    let nullability = |kind: &ColumnConstraintKind| {
        matches!(
            kind,
            ColumnConstraintKind::Null | ColumnConstraintKind::NotNull
        )
    };
    let new_computes = new.constraints.iter().any(|c| computes(&c.kind));
    let new_nullability =
        new.type_name.is_some() || new.constraints.iter().any(|c| nullability(&c.kind));
    let new_ttl = new
        .constraints
        .iter()
        .any(|c| matches!(c.kind, ColumnConstraintKind::Ttl(_)));
    let new_collate = new
        .constraints
        .iter()
        .any(|c| matches!(c.kind, ColumnConstraintKind::Collate(_)));
    let new_codec = new
        .constraints
        .iter()
        .any(|c| matches!(c.kind, ColumnConstraintKind::Codec(_)));
    let mut constraints: Vec<_> = old
        .constraints
        .iter()
        .filter(|c| {
            !(new_computes && computes(&c.kind))
                && !(new_nullability && nullability(&c.kind))
                && !(new_ttl && matches!(c.kind, ColumnConstraintKind::Ttl(_)))
                && !(new_collate && matches!(c.kind, ColumnConstraintKind::Collate(_)))
                && !(new_codec && matches!(c.kind, ColumnConstraintKind::Codec(_)))
        })
        .cloned()
        .collect();
    constraints.extend(new.constraints.iter().cloned());
    ColumnDef {
        name: old.name.clone(),
        type_name: new.type_name.clone().or_else(|| old.type_name.clone()),
        constraints,
    }
}

/** Whether a column participates in a local UNIQUE or either side of a FOREIGN KEY. */
fn is_relational_key(create: &CreateTable, name: &str) -> bool {
    let CreateTableBody::Columns {
        columns,
        constraints,
    } = &create.body
    else {
        return false;
    };
    if columns.iter().any(|column| {
        column.name.eq_ignore_ascii_case(name)
            && column
                .constraints
                .iter()
                .any(|constraint| matches!(constraint.kind, ColumnConstraintKind::Unique))
    }) {
        return true;
    }
    constraints.iter().any(|constraint| match &constraint.kind {
        TableConstraintKind::Unique { columns } => columns.iter().any(|column| {
            matches!(&column.target, IndexedColumnTarget::Name(column) if column.eq_ignore_ascii_case(name))
        }),
        TableConstraintKind::ForeignKey(key) => key
            .columns
            .iter()
            .any(|column| column.eq_ignore_ascii_case(name)),
        _ => false,
    })
}

/**
 * Splice the column texts `texts` into `sql` at `position`, keeping their order.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - `AFTER` names no column.
 * * The errors of the text rewrites.
 */
fn splice(
    sql: &str,
    columns: &[ColumnDef],
    texts: &[String],
    position: Option<&ColumnPosition>,
) -> Result<String> {
    let mut out = sql.to_string();
    let Some(position) = position else {
        for text in texts {
            out = alter_rewrite::splice_column_into_create(&out, text)?;
        }
        return Ok(out);
    };
    if let ColumnPosition::After(after) = position
        && find(columns, after).is_none()
    {
        return Err(Error::new(
            ErrorCode::UnknownColumn,
            format!("Wrong column name. Cannot find column {after} to insert after."),
        ));
    }
    // Each goes right at the same place, so the last goes first.
    for text in texts.iter().rev() {
        out = alter_rewrite::splice_column_at(&out, text, position)?;
    }
    Ok(out)
}

/**
 * Run the commands of one batch over `sql`, the table's stored `CREATE TABLE`, as the engine
 * validates them.
 *
 * * `keys` - the names of the table's sorting key columns.
 * * `types` - how a definition's types are read, to tell whether a `MODIFY COLUMN` changes one.
 *
 * # Returns
 *
 * The new text and what it asks of the parts ([`AppliedCommands`]). A command `IF EXISTS` or
 * `IF NOT EXISTS` lets pass does nothing.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - a column named is not there, or a `CHECK` reads a dropped one.
 * * `DUPLICATE_COLUMN` - an `ADD COLUMN` or `RENAME COLUMN` to a name in use.
 * * `DEPENDENT_OBJECTS_EXIST` - a `DROP COLUMN` of a column a `DEFAULT` reads.
 * * `ALTER_OF_COLUMN_IS_FORBIDDEN` - a `DROP`, `RENAME` or type change of a key column.
 * * `INVALID_DEFINITION` - a `DROP` of the last column, or an `ADD` with no type and no `DEFAULT`.
 * * `UNSUPPORTED_FEATURE` - renames that chain, a rename and a modify of one column, a rename of a
 *   whole `Nested`, or a command that is not one of a table's columns or settings.
 * * The errors of the text rewrites and of reading a type.
 *
 * # Examples
 *
 * ```ignore
 * let sql = "CREATE TABLE t(a Int64, b String) ENGINE = ColumnStore ORDER BY a";
 * let ast = parse("ALTER TABLE t DROP COLUMN b, ADD COLUMN c Int64 FIRST")?;
 * let Statement::AlterTable(alter) = &ast.statements[0] else { unreachable!() };
 * let applied = apply_commands(sql, "t", &["a".to_string()], types, &alter.commands)?;
 * assert_eq!(applied.changes, [ColumnChange::Drop("b".to_string())]);
 * ```
 */
pub(crate) fn apply_commands(
    sql: &str,
    owner: &str,
    keys: &[String],
    types: ColumnTypes<'_>,
    commands: &[AlterCommand],
) -> Result<AppliedCommands> {
    let mut out = AppliedCommands {
        sql: sql.to_string(),
        changes: Vec::new(),
        texts: Vec::new(),
        settings_changed: false,
        columns_changed: false,
    };
    let is_key = |name: &str| keys.iter().any(|key| key.eq_ignore_ascii_case(name));
    let (mut renamed_from, mut renamed_to, mut modified) =
        (HashSet::new(), HashSet::new(), HashSet::new());
    for command in commands {
        let create = parse_create(&out.sql)?;
        let columns = columns_of(&create)?;
        match command {
            AlterCommand::AddProjection { .. } | AlterCommand::AddIndex { .. } => {
                let mut create = create;
                let CreateTableBody::Columns { constraints, .. } = &mut create.body else {
                    unreachable!()
                };
                let (name, if_not_exists, projection) = match command {
                    AlterCommand::AddIndex {
                        index,
                        if_not_exists,
                    } => (&index.name, *if_not_exists, false),
                    AlterCommand::AddProjection {
                        projection,
                        if_not_exists,
                    } => (&projection.name, *if_not_exists, true),
                    _ => unreachable!(),
                };
                if constraints
                    .iter()
                    .any(|c| part_object(&c.kind, projection, name).is_some())
                {
                    if if_not_exists {
                        continue;
                    }
                    let label = if projection { "Projection" } else { "Index" };
                    return Err(Error::new(
                        ErrorCode::ObjectAlreadyExists,
                        format!("{label} {name} already exists"),
                    ));
                }
                let id = Some(coordinator_types::new_uuid()?);
                let kind = match command {
                    AlterCommand::AddIndex { index, .. } => {
                        TableConstraintKind::Index(coordinator_sql::IndexDeclaration {
                            id,
                            ..index.clone()
                        })
                    }
                    AlterCommand::AddProjection { projection, .. } => {
                        TableConstraintKind::Projection(coordinator_sql::ProjectionDeclaration {
                            id,
                            ..projection.clone()
                        })
                    }
                    _ => unreachable!(),
                };
                constraints.push(coordinator_sql::TableConstraint { name: None, kind });
                out.sql = format_create_table(&create, Layout::MultiLine);
            }
            AlterCommand::DropProjection { name, if_exists }
            | AlterCommand::DropIndex { name, if_exists } => {
                let mut create = create;
                let CreateTableBody::Columns { constraints, .. } = &mut create.body else {
                    unreachable!()
                };
                let projection = matches!(command, AlterCommand::DropProjection { .. });
                let entry = constraints
                    .iter()
                    .enumerate()
                    .find_map(|(i, c)| part_object(&c.kind, projection, name).map(|id| (i, id)));
                let Some((at, id)) = entry else {
                    if *if_exists {
                        continue;
                    }
                    let (code, label) = if projection {
                        (ErrorCode::UnknownProjection, "Projection")
                    } else {
                        (ErrorCode::UnknownIndex, "Index")
                    };
                    return Err(Error::new(code, format!("{label} {name} does not exist")));
                };
                constraints.remove(at);
                let id = id.ok_or_else(|| Error::format("Stored definition has no identity"))?;
                out.changes.push(ColumnChange::DropIndex(id));
                out.texts.push(format_alter_command(command));
                out.sql = format_create_table(&create, Layout::MultiLine);
            }
            AlterCommand::AddColumn {
                def,
                if_not_exists,
                position,
                keyword,
            } => {
                if def
                    .constraints
                    .iter()
                    .any(|constraint| matches!(constraint.kind, ColumnConstraintKind::Unique))
                {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "Adding a UNIQUE constraint through ALTER TABLE is not supported",
                    ));
                }
                if def.type_name.is_none() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "Data type have to be specified for column `{}` to add.",
                            def.name
                        ),
                    ));
                }
                require_keyword(*keyword, "ADD")?;
                if find(columns, &def.name).is_some() {
                    if *if_not_exists {
                        continue;
                    }
                    return Err(Error::new(
                        ErrorCode::DuplicateColumn,
                        format!(
                            "Cannot add column `{}`: column with this name already exists.",
                            def.name
                        ),
                    ));
                }
                let computes = def.constraints.iter().any(|c| {
                    matches!(
                        c.kind,
                        ColumnConstraintKind::Default(_) | ColumnConstraintKind::Generated { .. }
                    )
                });
                if def.type_name.is_none() && !computes {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        format!(
                            "Data type have to be specified for column `{}` to add.",
                            def.name
                        ),
                    ));
                }
                let text = format_column_def(def);
                let texts = if let Some(flattened) =
                    alter_rewrite::flatten_nested_column_def(&text)?
                {
                    let existing = def
                        .type_name
                        .as_deref()
                        .and_then(|ty| DataType::from_name(ty).ok())
                        .and_then(|dt| match dt {
                            DataType::Nested(nested) => (0..nested.elements.len())
                                .map(|i| format!("{}.{}", def.name, nested.element_name(i)))
                                .find(|col_name| find(columns, col_name).is_some()),
                            _ => None,
                        });
                    if let Some(conflict) = existing {
                        if *if_not_exists {
                            continue;
                        }
                        return Err(Error::new(
                            ErrorCode::DuplicateColumn,
                            format!(
                                "Cannot add column `{conflict}`: column with this name already exists.",
                            ),
                        ));
                    }
                    flattened
                } else {
                    vec![text]
                };
                out.sql = splice(&out.sql, columns, &texts, position.as_ref())?;
                out.columns_changed = true;
            }
            AlterCommand::DropColumn {
                name,
                if_exists,
                keyword,
            } => {
                require_keyword(*keyword, "DROP")?;
                let members: Vec<String> = if let Some(index) = find(columns, name) {
                    vec![columns[index].name.clone()]
                } else {
                    columns
                        .iter()
                        .filter(|c| {
                            split_nested_name(&c.name)
                                .is_some_and(|(group, _)| group.eq_ignore_ascii_case(name))
                        })
                        .map(|c| c.name.clone())
                        .collect()
                };
                if members.is_empty() {
                    if *if_exists {
                        continue;
                    }
                    return Err(Error::new(
                        ErrorCode::NotFoundColumnInBlock,
                        format!("Wrong column name. Cannot find column `{name}` to drop."),
                    ));
                }
                if columns.len() == members.len() {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Cannot DROP or CLEAR all columns.",
                    ));
                }
                for member in &members {
                    if is_key(member) || is_relational_key(&create, member) {
                        return Err(Error::new(
                            ErrorCode::AlterOfColumnIsForbidden,
                            format!(
                                "Trying to ALTER DROP key {member} column which is a part of key expression."
                            ),
                        ));
                    }
                    let create = parse_create(&out.sql)?;
                    check_drop(&create, owner, &types, member)?;
                    out.sql = alter_rewrite::remove_column_from_create(&out.sql, member)?;
                    out.changes.push(ColumnChange::Drop(member.clone()));
                    out.texts
                        .push(format_alter_command(&AlterCommand::DropColumn {
                            name: member.clone(),
                            if_exists: false,
                            keyword: true,
                        }));
                }
                out.columns_changed = true;
            }
            AlterCommand::RenameColumn {
                from,
                to,
                if_exists,
                keyword,
            } => {
                require_keyword(*keyword, "RENAME")?;
                if holds(&renamed_to, from) || holds(&renamed_from, to) {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "Transitive renames in a single ALTER query are not allowed (don't make sense).",
                    ));
                }
                if holds(&modified, from) || holds(&modified, to) {
                    return Err(rename_and_modify(from));
                }
                let Some(index) = find(columns, from) else {
                    if columns.iter().any(|c| {
                        split_nested_name(&c.name)
                            .is_some_and(|(group, _)| group.eq_ignore_ascii_case(from))
                    }) {
                        return Err(Error::new(
                            ErrorCode::UnsupportedFeature,
                            "Cannot rename whole Nested struct",
                        ));
                    }
                    if *if_exists {
                        continue;
                    }
                    return Err(Error::new(
                        ErrorCode::NotFoundColumnInBlock,
                        format!("Wrong column name. Cannot find column `{from}` to rename."),
                    ));
                };
                match (split_nested_name(from), split_nested_name(to)) {
                    (Some((a, _)), Some((b, _))) if !a.eq_ignore_ascii_case(b) => {
                        return Err(Error::new(
                            ErrorCode::InvalidDefinition,
                            "Cannot rename column from one nested name to another",
                        ));
                    }
                    (Some(_), None) | (None, Some(_)) => {
                        return Err(Error::new(
                            ErrorCode::InvalidDefinition,
                            "Cannot rename column from nested struct to normal column and vice versa",
                        ));
                    }
                    _ => {}
                }
                if find(columns, to).is_some() {
                    return Err(Error::new(
                        ErrorCode::DuplicateColumn,
                        format!("Cannot rename to `{to}`: column with this name already exists."),
                    ));
                }
                if is_key(from) || is_relational_key(&create, from) {
                    return Err(Error::new(
                        ErrorCode::AlterOfColumnIsForbidden,
                        format!(
                            "Trying to ALTER RENAME key {from} column which is a part of key expression."
                        ),
                    ));
                }
                // Parts use the stored spelling, even when the statement resolves another case.
                let from = &columns[index].name;
                renamed_from.insert(from.to_ascii_lowercase());
                renamed_to.insert(to.to_ascii_lowercase());
                out.sql = rename_table_column(&create, owner, &types, from, to)?;
                out.changes.push(ColumnChange::Rename {
                    from: from.clone(),
                    to: to.clone(),
                });
                out.texts
                    .push(format_alter_command(&AlterCommand::RenameColumn {
                        from: from.clone(),
                        to: to.clone(),
                        if_exists: false,
                        keyword: true,
                    }));
                out.columns_changed = true;
            }
            AlterCommand::ModifyColumn {
                def,
                if_exists,
                position,
            } => {
                if holds(&renamed_from, &def.name) || holds(&renamed_to, &def.name) {
                    return Err(rename_and_modify(&def.name));
                }
                let Some(index) = find(columns, &def.name) else {
                    if *if_exists {
                        continue;
                    }
                    return Err(Error::new(
                        ErrorCode::NotFoundColumnInBlock,
                        format!("Wrong column. Cannot find column `{}` to modify.", def.name),
                    ));
                };
                let adds_unique =
                    def.constraints
                        .iter()
                        .any(|constraint| matches!(constraint.kind, ColumnConstraintKind::Unique))
                        && !columns[index].constraints.iter().any(|constraint| {
                            matches!(constraint.kind, ColumnConstraintKind::Unique)
                        });
                if adds_unique {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "Adding a UNIQUE constraint through ALTER TABLE is not supported",
                    ));
                }
                let merged = merged_column(&columns[index], def);
                let (before, after) = (types.of(&columns[index])?, types.of(&merged)?);
                let is_partition_col = create
                    .storage
                    .as_ref()
                    .and_then(|s| s.partition_by.as_ref())
                    .is_some_and(|key| {
                        key.items()
                            .iter()
                            .any(|expr| expr_references_column(expr, &def.name))
                    });
                if is_partition_col && position.is_some() {
                    return Err(Error::new(
                        ErrorCode::AlterOfColumnIsForbidden,
                        format!(
                            "Reordering partition key column {} is not allowed because existing parts index partition bounds by column order.",
                            def.name
                        ),
                    ));
                }
                if before != after
                    && (is_key(&def.name)
                        || is_relational_key(&create, &def.name)
                        || is_partition_col)
                {
                    return Err(Error::new(
                        ErrorCode::AlterOfColumnIsForbidden,
                        format!(
                            "ALTER of key column {} from type {before} to type {after} is not safe because it can change the representation of primary key.",
                            def.name
                        ),
                    ));
                }
                modified.insert(def.name.to_ascii_lowercase());
                let text = format_column_def(&merged);
                out.sql = match position {
                    Some(position) if columns.len() > 1 => {
                        let without =
                            alter_rewrite::remove_column_from_create(&out.sql, &def.name)?;
                        let left = parse_create(&without)?;
                        splice(&without, columns_of(&left)?, &[text], Some(position))?
                    }
                    _ => alter_rewrite::replace_column_in_create(&out.sql, &def.name, &text)?,
                };
                if before != after {
                    out.changes.push(ColumnChange::Modify {
                        name: merged.name.clone(),
                        ty: after,
                    });
                    let mut mutation_def = def.clone();
                    mutation_def.name = merged.name.clone();
                    out.texts
                        .push(format_alter_command(&AlterCommand::ModifyColumn {
                            def: mutation_def,
                            if_exists: false,
                            position: None,
                        }));
                }
                out.columns_changed = true;
            }
            AlterCommand::ModifySetting(settings) => {
                out.sql = alter_rewrite::modify_settings_in_create(&out.sql, settings)?;
                out.settings_changed = true;
            }
            AlterCommand::ModifyTtl(rules) => {
                if rules.is_empty() {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "MODIFY TTL requires at least one rule",
                    ));
                }
                let mut create = parse_create(&out.sql)?;
                create.storage.get_or_insert_with(Default::default).ttl = rules.clone();
                out.sql = format_create_table(&create, Layout::MultiLine);
            }
            AlterCommand::RemoveTtl => {
                let mut create = parse_create(&out.sql)?;
                if let Some(storage) = &mut create.storage {
                    storage.ttl.clear();
                    if *storage == Default::default() {
                        create.storage = None;
                    }
                }
                out.sql = format_create_table(&create, Layout::MultiLine);
            }
            AlterCommand::RemoveColumnTtl { name, if_exists } => {
                let mut create = parse_create(&out.sql)?;
                let CreateTableBody::Columns { columns, .. } = &mut create.body else {
                    return Err(Error::internal("a stored CREATE TABLE has no column list"));
                };
                let Some(column) = columns
                    .iter_mut()
                    .find(|column| column.name.eq_ignore_ascii_case(name))
                else {
                    if *if_exists {
                        continue;
                    }
                    return Err(Error::new(
                        ErrorCode::NotFoundColumnInBlock,
                        format!("Wrong column. Cannot find column `{name}` to modify."),
                    ));
                };
                column
                    .constraints
                    .retain(|constraint| !matches!(constraint.kind, ColumnConstraintKind::Ttl(_)));
                out.sql = format_create_table(&create, Layout::MultiLine);
            }
            AlterCommand::Delete { .. }
            | AlterCommand::Update { .. }
            | AlterCommand::ClearIndex { .. }
            | AlterCommand::RealizeProjection { .. }
            | AlterCommand::RealizeIndex { .. }
            | AlterCommand::RealizeTtl
            | AlterCommand::EnableTrigger { .. }
            | AlterCommand::DisableTrigger { .. }
            | AlterCommand::DropPartition { .. }
            | AlterCommand::DetachPartition { .. }
            | AlterCommand::AttachPartition { .. }
            | AlterCommand::AttachPart { .. }
            | AlterCommand::MovePartition { .. } => {
                return Err(Error::internal(
                    "a batch of column commands holds another command",
                ));
            }
        }
    }
    Ok(out)
}

/** Find a per-part definition in its own SQL namespace. Its UUID is absent only in user DDL. */
fn part_object(kind: &TableConstraintKind, projection: bool, name: &str) -> Option<Option<u128>> {
    match kind {
        TableConstraintKind::Index(i) if !projection && i.name.eq_ignore_ascii_case(name) => {
            Some(i.id)
        }
        TableConstraintKind::Projection(p) if projection && p.name.eq_ignore_ascii_case(name) => {
            Some(p.id)
        }
        _ => None,
    }
}

/**
 * Rewrite column definitions, constraints, and storage expressions structurally on
 * `RENAME COLUMN`, leaving data types, engines, settings, function names, and parent
 * table/column names in `FOREIGN KEY` clauses untouched.
 */
fn rename_table_column(
    create: &CreateTable,
    owner: &str,
    types: &ColumnTypes<'_>,
    from: &str,
    to: &str,
) -> Result<String> {
    let mut create = create.clone();
    let has_indexes = matches!(
        &create.body,
        CreateTableBody::Columns { constraints, .. }
            if constraints
                .iter()
                .any(|c| matches!(c.kind, TableConstraintKind::Index(_)))
    );
    let index_context = if has_indexes {
        let mut checked = create.clone();
        checked.name.name = owner.to_owned();
        let table = crate::table_def_from_ast(&checked, types.inference)?;
        let inference = types
            .inference
            .ok_or_else(|| Error::internal("Index keys require expression type inference"))?;
        Some((table, inference))
    } else {
        None
    };

    let rename_expr = |expr: &mut coordinator_sql::Expr| {
        crate::drop_checks::rename_column_in_expr(expr, owner, from, to);
    };

    let CreateTableBody::Columns {
        columns,
        constraints,
    } = &mut create.body
    else {
        return Err(Error::internal("a stored CREATE TABLE has no column list"));
    };

    for column in columns {
        if column.name.eq_ignore_ascii_case(from) {
            column.name = to.to_owned();
        }
        for constraint in &mut column.constraints {
            match &mut constraint.kind {
                ColumnConstraintKind::Default(coordinator_sql::DefaultValue::Expr {
                    expr,
                    sql,
                }) => {
                    rename_expr(expr);
                    *sql = format_expr(expr);
                }
                ColumnConstraintKind::Generated { expr, .. } | ColumnConstraintKind::Ttl(expr) => {
                    rename_expr(expr)
                }
                ColumnConstraintKind::PrimaryKey
                | ColumnConstraintKind::NotNull
                | ColumnConstraintKind::Null
                | ColumnConstraintKind::Unique
                | ColumnConstraintKind::Default(coordinator_sql::DefaultValue::Literal(_))
                | ColumnConstraintKind::Codec(_)
                | ColumnConstraintKind::Identity(_)
                | ColumnConstraintKind::Collate(_) => {}
            }
        }
    }

    for constraint in constraints {
        match &mut constraint.kind {
            TableConstraintKind::Check(expr) => rename_expr(expr),
            TableConstraintKind::PrimaryKey { columns }
            | TableConstraintKind::Unique { columns } => {
                for column in columns {
                    match &mut column.target {
                        IndexedColumnTarget::Name(name) if name.eq_ignore_ascii_case(from) => {
                            *name = to.to_owned();
                        }
                        IndexedColumnTarget::Name(_) => {}
                        IndexedColumnTarget::Expr(expr) => rename_expr(expr),
                    }
                }
            }
            TableConstraintKind::ForeignKey(key) => {
                // Only local columns belong to this table; parent table and columns stay intact.
                for column in &mut key.columns {
                    if column.eq_ignore_ascii_case(from) {
                        *column = to.to_owned();
                    }
                }
            }
            TableConstraintKind::Projection(projection) => {
                for column in projection.keys.iter_mut().chain(
                    projection
                        .aggregates
                        .iter_mut()
                        .filter_map(|(_, column)| column.as_mut()),
                ) {
                    if column.eq_ignore_ascii_case(from) {
                        *column = to.to_owned();
                    }
                }
            }
            TableConstraintKind::Index(index) => {
                let (table, inference) = index_context
                    .as_ref()
                    .expect("index context built when indexes exist");
                crate::drop_checks::rename_index_column(
                    &mut index.expr,
                    table,
                    *inference,
                    from,
                    to,
                )?;
            }
        }
    }

    if let Some(storage) = &mut create.storage {
        for key in storage
            .partition_by
            .iter_mut()
            .chain(storage.primary_key.iter_mut())
            .chain(storage.order_by.iter_mut())
        {
            for expr in &mut key.elements {
                rename_expr(expr);
            }
        }
        if let Some(sample_by) = &mut storage.sample_by {
            rename_expr(sample_by);
        }
        for rule in &mut storage.ttl {
            rename_expr(&mut rule.expr);
            match &mut rule.action {
                TtlAction::Delete { predicate } => {
                    if let Some(expr) = predicate {
                        rename_expr(expr);
                    }
                }
                TtlAction::Rollup { group_by, set } => {
                    for expr in group_by {
                        rename_expr(expr);
                    }
                    for (target, expr) in set {
                        if target.eq_ignore_ascii_case(from) {
                            *target = to.to_owned();
                        }
                        rename_expr(expr);
                    }
                }
                TtlAction::MoveDisk(_) | TtlAction::MoveVolume(_) | TtlAction::Recompress(_) => {}
            }
        }
    }

    Ok(format_create_table(&create, Layout::MultiLine))
}

/**
 * Refuse a column command written without `COLUMN`, which a table of an engine with mutations
 * does not take.
 *
 * # Errors
 *
 * `SYNTAX_ERROR` when it was left out.
 */
fn require_keyword(keyword: bool, command: &str) -> Result<()> {
    if keyword {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::SyntaxError,
        format!("expected COLUMN after {command} in ALTER TABLE"),
    ))
}

/** `UNSUPPORTED_FEATURE` for one batch that renames and modifies one column. */
fn rename_and_modify(name: &str) -> Error {
    Error::new(
        ErrorCode::UnsupportedFeature,
        format!("Cannot rename and modify the same column `{name}` in a single ALTER query."),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rename_sql(create_sql: &str, owner: &str, from: &str, to: &str) -> CreateTable {
        let create = parse_create(create_sql).unwrap();
        let out = rename_table_column(&create, owner, &ColumnTypes { inference: None }, from, to)
            .unwrap();
        parse_create(&out).unwrap()
    }

    #[test]
    fn rename_column_preserves_types_engines_settings_functions_and_foreign_key_targets() {
        // Renaming a column whose name matches a type name, engine name, setting name,
        // function name, constraint name, or FOREIGN KEY parent table/column must only
        // rename column definitions and column references of this table.
        let sql = "\
            CREATE TABLE _ ( \
                id Int64, \
                string String, \
                memory Int64, \
                length Int64, \
                index_step Int64, \
                parent Int64, \
                pid Int64, \
                g Int64 ALIAS length(string), \
                CONSTRAINT chk CHECK (length(string) > 0 AND memory > 0 AND string <> 'string'), \
                FOREIGN KEY (pid) REFERENCES parent (id) \
            ) ENGINE = MemoryStore SETTINGS index_step = 8192";

        let renamed = rename_sql(sql, "child", "string", "text_val");
        let CreateTableBody::Columns { columns, .. } = &renamed.body else {
            unreachable!();
        };
        let col = columns.iter().find(|c| c.name == "text_val").unwrap();
        assert_eq!(col.type_name.as_deref(), Some("String"));

        let renamed = rename_sql(sql, "child", "memory", "mem");
        assert_eq!(
            renamed
                .storage
                .as_ref()
                .unwrap()
                .engine
                .as_ref()
                .unwrap()
                .name,
            "MemoryStore"
        );

        let renamed = rename_sql(sql, "child", "index_step", "step");
        assert_eq!(
            renamed.storage.as_ref().unwrap().settings[0].name,
            "index_step"
        );

        let renamed = rename_sql(sql, "child", "length", "len_col");
        let CreateTableBody::Columns {
            columns,
            constraints,
        } = &renamed.body
        else {
            unreachable!();
        };
        let g = columns.iter().find(|c| c.name == "g").unwrap();
        assert!(
            format_column_def(g).contains("length(string)"),
            "function call must not be renamed: {}",
            format_column_def(g)
        );
        let check_sql = format_create_table(&renamed, Layout::OneLine);
        assert!(check_sql.contains("length(string) > 0"), "{check_sql}");
        assert!(!constraints.is_empty());

        let renamed = rename_sql(sql, "child", "parent", "parent_col");
        let CreateTableBody::Columns { constraints, .. } = &renamed.body else {
            unreachable!();
        };
        let fk = constraints
            .iter()
            .find_map(|c| match &c.kind {
                TableConstraintKind::ForeignKey(fk) => Some(fk),
                _ => None,
            })
            .unwrap();
        assert_eq!(fk.references.name, "parent");
        assert_eq!(fk.referenced_columns, ["id"]);

        let renamed = rename_sql(sql, "child", "id", "child_id");
        let CreateTableBody::Columns { constraints, .. } = &renamed.body else {
            unreachable!();
        };
        let fk = constraints
            .iter()
            .find_map(|c| match &c.kind {
                TableConstraintKind::ForeignKey(fk) => Some(fk),
                _ => None,
            })
            .unwrap();
        assert_eq!(fk.referenced_columns, ["id"]);
    }

    #[test]
    fn rename_column_rewrites_ttl_and_respects_lambda_shadowing() {
        let sql = "\
            CREATE TABLE _ ( \
                ts DateTime, \
                val Int64, \
                arr Array(Int64), \
                mapped Array(Int64) ALIAS arrayMap(val -> val + 1, arr) \
            ) ENGINE = ColumnStore ORDER BY ts \
            TTL ts + INTERVAL 1 DAY DELETE WHERE val > 0";

        let renamed = rename_sql(sql, "t", "val", "amount");
        let rendered = format_create_table(&renamed, Layout::OneLine);
        assert!(rendered.contains("DELETE WHERE amount > 0"), "{rendered}");
        assert!(
            rendered.contains("arrayMap(val -> val + 1, arr)"),
            "lambda parameter must not be renamed: {rendered}"
        );
    }

    #[test]
    fn modify_column_replaces_existing_codec_instead_of_duplicating_it() {
        let sql =
            "CREATE TABLE _ (id Int64, v Int64 CODEC(DELTA, LZ4)) ENGINE = ColumnStore ORDER BY id";
        let ast = parse("ALTER TABLE t MODIFY COLUMN v Int64 CODEC(ZSTD)").unwrap();
        let Statement::AlterTable(alter) = &ast.statements[0] else {
            unreachable!();
        };
        let applied = apply_commands(
            sql,
            "t",
            &["id".to_string()],
            ColumnTypes { inference: None },
            &alter.commands,
        )
        .unwrap();
        let create = parse_create(&applied.sql).unwrap();
        let CreateTableBody::Columns { columns, .. } = &create.body else {
            unreachable!();
        };
        let v = columns.iter().find(|c| c.name == "v").unwrap();
        let codecs: Vec<_> = v
            .constraints
            .iter()
            .filter_map(|c| match &c.kind {
                ColumnConstraintKind::Codec(specs) => Some(specs),
                _ => None,
            })
            .collect();
        assert_eq!(
            codecs.len(),
            1,
            "old CODEC must be replaced: {}",
            applied.sql
        );
        assert_eq!(codecs[0].len(), 1);
        assert_eq!(codecs[0][0].name, "ZSTD");
    }

    #[test]
    fn add_column_if_not_exists_for_existing_nested_column_is_a_noop() {
        let sql = r#"CREATE TABLE _ (id Int64, "n.a" Array(Int64), "n.b" Array(String)) ENGINE = ColumnStore ORDER BY id"#;
        let ast =
            parse("ALTER TABLE t ADD COLUMN IF NOT EXISTS n Nested(a Int64, b String)").unwrap();
        let Statement::AlterTable(alter) = &ast.statements[0] else {
            unreachable!();
        };
        let applied = apply_commands(
            sql,
            "t",
            &["id".to_string()],
            ColumnTypes { inference: None },
            &alter.commands,
        )
        .unwrap();
        assert_eq!(applied.sql, sql);
        assert!(!applied.columns_changed);

        let ast_dup = parse("ALTER TABLE t ADD COLUMN n Nested(a Int64, b String)").unwrap();
        let Statement::AlterTable(alter_dup) = &ast_dup.statements[0] else {
            unreachable!();
        };
        let err = apply_commands(
            sql,
            "t",
            &["id".to_string()],
            ColumnTypes { inference: None },
            &alter_dup.commands,
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::DuplicateColumn);
    }
}
