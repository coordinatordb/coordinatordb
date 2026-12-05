use coordinator_catalog::TableDef;
use coordinator_types::{DataType, DatabaseId, Result};

use crate::bind::{Scope, Source, bind_condition};
use crate::plan::{CheckConstraint, NestedFill, NestedSizes};
use crate::plan_ctx::PlanCtx;

pub(crate) fn compile_checks(ctx: &mut PlanCtx, def: &TableDef) -> Result<Vec<CheckConstraint>> {
    if def.checks.is_empty() {
        return Ok(Vec::new());
    }
    // CHECK reads the completed logical row: column `i` binds to register `Column(i)`.
    let sources = [Source::base_table(
        def.name.clone(),
        def,
        DatabaseId::DEFAULT,
        0,
    )];
    let scope = Scope::new(&sources);

    // Catalog validation excludes subqueries from CHECK expressions, so binding these
    // expressions cannot allocate subquery or CTE IDs and needs no trial-bind savepoint.

    let mut out = Vec::with_capacity(def.checks.len());
    for check in &def.checks {
        out.push(CheckConstraint {
            expr: bind_condition(&scope, ctx, &check.expr, "CHECK")?,
            detail: def.name.clone(),
        });
    }
    Ok(out)
}

/**
 * The `Nested` structures of `def` whose arrays a written row must hold at one length:
 * those of more than one column (`TableDef::nested_groups`), and with `written`, only
 * those with a column in that set.
 *
 * # Examples
 *
 * ```text
 * t(id Int64, "n.a" Array(UInt8), "n.b" Array(String), "m.c" Array(Int8))
 *   compile_nested_sizes(t, None)       [n: (1, n.a), (2, n.b)]
 *   compile_nested_sizes(t, Some(&[0])) []
 * ```
 */
pub(crate) fn compile_nested_sizes(def: &TableDef, written: Option<&[usize]>) -> Vec<NestedSizes> {
    def.nested_groups()
        .into_iter()
        .filter(|g| {
            g.columns.len() > 1 && written.is_none_or(|w| g.columns.iter().any(|c| w.contains(c)))
        })
        .map(|g| NestedSizes {
            name: g.name.to_string(),
            columns: g
                .columns
                .iter()
                .map(|&i| (i, def.columns[i].name.clone()))
                .collect(),
        })
        .collect()
}

/**
 * The columns of `def`'s `Nested` structures that an `INSERT` naming the columns
 * `supplied` leaves out with no `DEFAULT` of their own, while it names another column of
 * the same structure: each takes the length of the first such column in `supplied`
 * ([`NestedFill`]). A generated column is never filled.
 */
pub(crate) fn compile_nested_fills(def: &TableDef, supplied: &[usize]) -> Vec<NestedFill> {
    let mut fills = Vec::new();
    for group in def.nested_groups() {
        let Some(&like) = supplied.iter().find(|c| group.columns.contains(c)) else {
            continue;
        };
        for &column in &group.columns {
            let c = &def.columns[column];
            if supplied.contains(&column) || c.default.is_some() || c.generated.is_some() {
                continue;
            }
            let DataType::Array(element) = &c.data_type else {
                continue;
            };
            fills.push(NestedFill {
                column,
                like,
                element: element.default_value(),
            });
        }
    }
    fills
}
