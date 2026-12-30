/*! Validation and binding of table and column lifecycle definitions. */

use std::cell::Cell;
use std::collections::HashSet;

use coordinator_catalog::TableDef;
use coordinator_expr::AggregateCall;
use coordinator_sql::{CodecSpec, Expr, Literal, NumberValue, TtlAction, format_expr};
use coordinator_types::{CastMode, Caster, DataType, Error, ErrorCode, Result};

use crate::bind::expr::bind_ttl_aggregate;
use crate::bind::{Scope, Source, bind_condition, bind_typed};
use crate::compile::generated::collect_column_refs;
use crate::compile::mutation::PlannedRowExpr;
use crate::plan_ctx::PlanCtx;

/** A complete lifecycle definition bound over the table's logical row. */
#[derive(Debug, Clone)]
pub struct PlannedTtl {
    /** Ordered table rules. */
    pub rules: Vec<PlannedTtlRule>,
    /** Column expiration rules by stored column position. */
    pub columns: Vec<PlannedColumnTtl>,
}

/** A bound temporal expression and the physical type needed to decode its values. */
#[derive(Debug, Clone)]
pub struct PlannedTemporal {
    /** The expression bound over the logical row. */
    pub expr: PlannedRowExpr,
    /** Its possibly nullable temporal result type. */
    pub ty: DataType,
}

/** One bound table lifecycle rule. */
#[derive(Debug, Clone)]
pub struct PlannedTtlRule {
    /** The expiration expression. */
    pub expr: PlannedTemporal,
    /** Its bound operation. */
    pub action: PlannedTtlAction,
}

/** A bound table lifecycle operation. */
#[derive(Debug, Clone)]
pub enum PlannedTtlAction {
    /** Remove matching expired rows. */
    Delete {
        /** An optional additional row condition. */
        predicate: Option<PlannedRowExpr>,
    },
    /** Fold expired rows into key-prefix groups. */
    Rollup {
        /** Stored primary-key positions forming each group. */
        group_by: Vec<usize>,
        /** Aggregate assignments by output column position. */
        set: Vec<(usize, AggregateCall)>,
    },
    /** Move a fully expired part to a disk. */
    MoveDisk(String),
    /** Move a fully expired part to a volume. */
    MoveVolume(String),
    /** Rewrite a fully expired part with this codec. */
    Recompress(coordinator_sql::CodecSpec),
}

/** One bound column expiration rule. */
#[derive(Debug, Clone)]
pub struct PlannedColumnTtl {
    /** The output column replaced by its type default. */
    pub position: usize,
    /** The expiration expression. */
    pub expr: PlannedTemporal,
}

/** Validate and bind every lifecycle expression in `def`. */
pub(crate) fn compile_ttl(ctx: &mut PlanCtx, def: &TableDef) -> Result<PlannedTtl> {
    let sources = [Source::base_table(
        def.name.clone(),
        def,
        coordinator_types::DatabaseId::DEFAULT,
        0,
    )];
    let scope = Scope::new(&sources);
    let nondeterministic = Cell::new(false);
    let scope = Scope {
        nondeterministic: Some(&nondeterministic),
        ..scope
    };
    let mut rules = Vec::new();
    let mut has_rollup = false;
    if let Some(storage) = &def.storage.clause {
        for rule in &storage.ttl {
            let expr = temporal(&scope, ctx, def, &rule.expr, "table TTL")?;
            let action = match &rule.action {
                TtlAction::Delete { predicate } => PlannedTtlAction::Delete {
                    predicate: predicate
                        .as_ref()
                        .map(|expr| self::predicate(&scope, ctx, def, expr))
                        .transpose()?,
                },
                TtlAction::Rollup { group_by, set } => {
                    if has_rollup {
                        return Err(invalid("a table takes at most one TTL GROUP BY rule"));
                    }
                    has_rollup = true;
                    PlannedTtlAction::Rollup {
                        group_by: rollup_keys(def, group_by)?,
                        set: rollup_assignments(&scope, ctx, def, set)?,
                    }
                }
                TtlAction::MoveDisk(disk) => PlannedTtlAction::MoveDisk(disk.clone()),
                TtlAction::MoveVolume(volume) => PlannedTtlAction::MoveVolume(volume.clone()),
                TtlAction::Recompress(codec) => {
                    validate_codec(codec)?;
                    PlannedTtlAction::Recompress(codec.clone())
                }
            };
            rules.push(PlannedTtlRule { expr, action });
        }
    }

    let key = def.storage.sorting_key.as_ref();
    let partition_key = def.storage.partition_key.as_ref();
    let mut columns = Vec::new();
    let mut seen = HashSet::new();
    for (position, column) in def.columns.iter().enumerate() {
        let Some(expr) = &column.ttl else {
            continue;
        };
        if !seen.insert(position) {
            return Err(invalid(format!(
                "column {} has more than one TTL rule",
                column.name
            )));
        }
        if !def.stores_column(position) {
            return Err(invalid(format!(
                "virtual column {} cannot have TTL",
                column.name
            )));
        }
        if key.is_some_and(|key| key.columns.contains(&position)) {
            return Err(invalid(format!(
                "sorting key column {} cannot have TTL",
                column.name
            )));
        }
        if partition_key.is_some_and(|key| key.columns.contains(&position)) {
            return Err(invalid(format!(
                "partition key column {} cannot have TTL",
                column.name
            )));
        }
        columns.push(PlannedColumnTtl {
            position,
            expr: temporal(
                &scope,
                ctx,
                def,
                expr,
                &format!("TTL of column {}", column.name),
            )?,
        });
    }
    Ok(PlannedTtl { rules, columns })
}

/** Bind a deterministic, row-dependent temporal expiration expression. */
fn temporal(
    scope: &Scope,
    ctx: &mut PlanCtx,
    def: &TableDef,
    expr: &Expr,
    owner: &str,
) -> Result<PlannedTemporal> {
    let bound = bind_typed(scope, ctx, expr)?;
    reject_subqueries(ctx, owner)?;
    reject_nondeterministic(scope, owner)?;
    if !bound.ty.remove_nullable().is_date_or_date_time() {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "{owner} expiration expression must return Date, Date32, DateTime or DateTime64, not {}",
                bound.ty
            ),
        ));
    }
    let planned = PlannedRowExpr::of(bound.expr);
    if planned.reads.is_empty() {
        return Err(invalid(format!(
            "{owner} expiration expression must read a table column"
        )));
    }
    reject_virtual_reads(
        def,
        &planned.reads,
        &format!("{owner} expiration expression"),
    )?;
    Ok(PlannedTemporal {
        expr: planned,
        ty: bound.ty,
    })
}

/** Bind an optional deterministic row predicate. */
fn predicate(
    scope: &Scope,
    ctx: &mut PlanCtx,
    def: &TableDef,
    expr: &Expr,
) -> Result<PlannedRowExpr> {
    let expr = bind_condition(scope, ctx, expr, "TTL WHERE")?;
    reject_subqueries(ctx, "TTL WHERE")?;
    reject_nondeterministic(scope, "TTL WHERE")?;
    let planned = PlannedRowExpr::of(expr);
    reject_virtual_reads(def, &planned.reads, "TTL WHERE")?;
    Ok(planned)
}

/** Reject lifecycle expressions that read virtual (`ALIAS`) columns absent from stored rows. */
fn reject_virtual_reads(def: &TableDef, reads: &[usize], owner: &str) -> Result<()> {
    if reads.iter().any(|&position| !def.stores_column(position)) {
        return Err(invalid(format!("{owner} cannot read a virtual column")));
    }
    Ok(())
}

/** Reject a lifecycle expression that would need an external subquery result. */
fn reject_subqueries(ctx: &PlanCtx, owner: &str) -> Result<()> {
    if ctx.subqueries.is_empty() {
        return Ok(());
    }
    Err(invalid(format!("{owner} cannot contain a subquery")))
}

/** Reject clock- or RNG-dependent lifecycle decisions. */
fn reject_nondeterministic(scope: &Scope, owner: &str) -> Result<()> {
    if !scope.nondeterministic.is_some_and(|flag| flag.get()) {
        return Ok(());
    }
    Err(invalid(format!(
        "{owner} must be deterministic; clock and random functions are not allowed"
    )))
}

/** Resolve the required stored primary-key prefix for a rollup. */
fn rollup_keys(def: &TableDef, group_by: &[Expr]) -> Result<Vec<usize>> {
    if group_by.is_empty() {
        return Err(invalid("TTL GROUP BY requires at least one key"));
    }
    let primary = def
        .storage
        .sorting_key
        .as_ref()
        .map(|key| key.primary())
        .filter(|key| !key.is_empty())
        .ok_or_else(|| invalid("TTL GROUP BY requires a nonempty primary key"))?;
    if group_by.len() > primary.len() {
        return Err(invalid("TTL GROUP BY is longer than the primary key"));
    }
    let mut keys = Vec::with_capacity(group_by.len());
    for (index, expr) in group_by.iter().enumerate() {
        let Expr::Column {
            schema: None,
            table: None,
            name,
        } = expr
        else {
            return Err(invalid(
                "TTL GROUP BY currently requires stored primary-key columns, not expressions",
            ));
        };
        let position = def
            .columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownColumn,
                    format!("TTL GROUP BY references unknown column {name}"),
                )
            })?;
        if position != primary[index] {
            return Err(invalid(format!(
                "TTL GROUP BY key {} is not the primary-key prefix column {}",
                format_expr(expr),
                def.columns[primary[index]].name
            )));
        }
        keys.push(position);
    }
    Ok(keys)
}

/** Bind aggregate assignments and check their output contracts. */
fn rollup_assignments(
    scope: &Scope,
    ctx: &mut PlanCtx,
    def: &TableDef,
    assignments: &[(String, Expr)],
) -> Result<Vec<(usize, AggregateCall)>> {
    if assignments.is_empty() {
        return Err(invalid("TTL GROUP BY requires at least one SET assignment"));
    }
    // Reject every sorting key column, not just the primary key prefix: rollup output is
    // emitted after kept rows in its group, so rewriting a sorting-key suffix would break
    // merged part ordering.
    let sorting_key = def
        .storage
        .sorting_key
        .as_ref()
        .map(|key| key.columns.as_slice())
        .unwrap_or(&[]);
    let partition_key = def
        .storage
        .partition_key
        .as_ref()
        .map(|key| key.columns.as_slice())
        .unwrap_or(&[]);
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(assignments.len());
    for (name, expr) in assignments {
        let position = def
            .columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownColumn,
                    format!("TTL SET references unknown column {name}"),
                )
            })?;
        if !seen.insert(position) {
            return Err(invalid(format!(
                "TTL SET assigns column {name} more than once"
            )));
        }
        if sorting_key.contains(&position) {
            return Err(invalid(format!(
                "TTL SET cannot assign sorting key column {name}"
            )));
        }
        if partition_key.contains(&position) {
            return Err(invalid(format!(
                "TTL SET cannot assign partition key column {name}"
            )));
        }
        if !def.stores_column(position) {
            return Err(invalid(format!(
                "TTL SET cannot assign virtual column {name}"
            )));
        }
        let (call, result) = bind_ttl_aggregate(scope, ctx, expr)?;
        reject_subqueries(ctx, "TTL SET")?;
        reject_nondeterministic(scope, "TTL SET")?;
        let mut reads = Vec::new();
        for arg in &call.args {
            collect_column_refs(arg, &mut reads);
        }
        if let Some(filter) = &call.filter {
            collect_column_refs(filter, &mut reads);
        }
        for key in &call.order_by {
            collect_column_refs(&key.expr, &mut reads);
        }
        reject_virtual_reads(def, &reads, "TTL SET")?;
        Caster::new(&result, &def.columns[position].data_type, CastMode::Cast)?;
        out.push((position, call));
    }
    Ok(out)
}

/** Validate a codec before its definition reaches storage. */
fn validate_codec(codec: &CodecSpec) -> Result<()> {
    let name = codec.name.to_ascii_uppercase();
    if matches!(name.as_str(), "NONE" | "LZ4") {
        if codec.args.is_empty() {
            return Ok(());
        }
        return Err(invalid(format!("{name} takes no arguments")));
    }
    if !matches!(name.as_str(), "ZSTD" | "ZSTD_DICT") {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("unsupported block codec {}", codec.name),
        ));
    }
    match codec.args.as_slice() {
        [] => Ok(()),
        [Literal::Number(number)] => match number.value {
            NumberValue::UInt64(level) if level <= 22 => Ok(()),
            NumberValue::Int64(level) if (-5..=22).contains(&level) => Ok(()),
            _ => Err(invalid(format!(
                "{name} level must be an integer from -5 to 22"
            ))),
        },
        _ => Err(invalid(format!("{name} takes at most one integer level"))),
    }
}

/** Construct an invalid lifecycle definition error. */
fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidDefinition, message.into())
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::{
        CatalogSnapshot, PartitionKey, SortingKey, TableDef, table_def_from_ast,
    };
    use coordinator_functions::FunctionRegistry;
    use coordinator_sql::{Expr, Statement, parse};
    use coordinator_types::{DataType, DatabaseId, ErrorCode};

    use crate::compile::ttl::compile_ttl;
    use crate::plan_ctx::PlanCtx;

    fn table_with_partition(ddl: &str) -> TableDef {
        let Statement::CreateTable(create) = parse(ddl).unwrap().statements.remove(0) else {
            panic!("expected CREATE TABLE");
        };
        let mut def = table_def_from_ast(&create, None).unwrap();
        def.storage.clause = create.storage;
        def.storage.sorting_key = Some(SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        def.storage.partition_key = Some(PartitionKey {
            exprs: vec![Expr::Column {
                schema: None,
                table: None,
                name: "p".to_owned(),
            }],
            data_types: vec![DataType::UInt32],
            columns: vec![1],
        });
        def
    }

    #[test]
    fn ttl_rejects_column_expiration_and_rollup_set_on_partition_key_columns() {
        let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let registry = FunctionRegistry::builtins();

        // Column TTL on partition key `p` would reset `p` to default inside an existing part.
        let col_ttl_def = table_with_partition(
            "CREATE TABLE t (id UInt64, p UInt32 TTL ts + INTERVAL 1 DAY, ts DateTime, v Int64) ENGINE = ColumnStore PARTITION BY p ORDER BY id",
        );
        let mut ctx = PlanCtx::new(&registry, &catalog);
        let err = compile_ttl(&mut ctx, &col_ttl_def)
            .expect_err("column TTL on partition key must be rejected");
        assert_eq!(err.error_code(), ErrorCode::InvalidDefinition);

        // TTL GROUP BY SET on partition key `p` would rewrite `p` without re-partitioning.
        let rollup_def = table_with_partition(
            "CREATE TABLE t (id UInt64, p UInt32, ts DateTime, v Int64) ENGINE = ColumnStore PARTITION BY p ORDER BY id TTL ts + INTERVAL 1 DAY GROUP BY id SET p = max(p)",
        );
        let mut ctx = PlanCtx::new(&registry, &catalog);
        let err = compile_ttl(&mut ctx, &rollup_def)
            .expect_err("TTL GROUP BY SET on partition key must be rejected");
        assert_eq!(err.error_code(), ErrorCode::InvalidDefinition);

        // Non-key columns remain allowed in both column TTL and TTL GROUP BY SET.
        let valid_def = table_with_partition(
            "CREATE TABLE t (id UInt64, p UInt32, ts DateTime, v Int64 TTL ts + INTERVAL 1 DAY) ENGINE = ColumnStore PARTITION BY p ORDER BY id TTL ts + INTERVAL 2 DAY GROUP BY id SET v = sum(v)",
        );
        let mut ctx = PlanCtx::new(&registry, &catalog);
        compile_ttl(&mut ctx, &valid_def).expect("non-key TTL rules must remain valid");
    }
}
