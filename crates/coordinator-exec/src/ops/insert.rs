/*!
 * Streaming INSERT over append-only table engines. Source cursors keep their statement
 * snapshot while rows are converted, checked and appended in bounded engine blocks.
 */

use coordinator_catalog::Catalog;
use coordinator_plan::{Insert, Plan};
use coordinator_storage::StorageSet;
use coordinator_types::{Error, Result, Row, Value, value_bytes};

use crate::RowCursor;
use crate::env::Env;
use crate::ops::constraints::{check_nested_sizes, enforce_checks};
use crate::ops::generated::RowFills;
use crate::row::resolve_base_table;
use crate::runner::build_cursor;
use crate::runtime::Runtime;

/**
 * Build an INSERT cursor. Its first pull appends its source and subsequent pulls are empty.
 *
 * # Errors
 *
 * Errors from resolving, evaluating, checking or appending rows occur on the first pull.
 */
pub(crate) fn insert<'e>(
    node: &'e Insert,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
) -> Result<Box<dyn RowCursor + 'e>> {
    Ok(Box::new(InsertCursor {
        node,
        catalog,
        storage,
        plan,
        outer,
        built: false,
    }))
}

/** An INSERT keeps its source snapshot until the engine finishes its current statement. */
struct InsertCursor<'e> {
    node: &'e Insert,
    catalog: &'e dyn Catalog,
    storage: StorageSet<'e>,
    plan: &'e Plan,
    outer: &'e [Value],
    built: bool,
}

impl RowCursor for InsertCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if self.built {
            return Ok(None);
        }
        self.built = true;
        let node = self.node;
        let def = resolve_base_table(self.catalog, node.db, &node.table)?;
        if node.column_count != def.columns.len() {
            return Err(Error::internal(
                "INSERT column count differs from its table",
            ));
        }
        let table = self.storage.writable(self.catalog, node.db, def)?;
        let view = self.storage.view();
        let own = view.one(node.db)?;
        let env = Env {
            catalog: self.catalog,
            storage: own,
            plan: self.plan,
        };
        let mut source = build_cursor(
            &node.source,
            Env {
                storage: view,
                ..env
            },
            self.outer,
        )?;
        let mut fills = RowFills::new(&node.fills, node.column_count);
        while let Some(row) = source.next_row(rt)? {
            let clean = clean_source_row(&row, node.source_width)?;
            let mut logical = map_row(node, clean, node.column_count)?;
            if !node.fills.is_empty() {
                fills.compute(&mut logical, env, rt)?;
            }
            check_nested_sizes(&node.nested, &logical)?;
            if !node.checks.is_empty() {
                let mut ctx = crate::context::EvalCtx {
                    rt,
                    env,
                    outer: &logical,
                };
                enforce_checks(&node.checks, &logical, &mut ctx)?;
            }
            let bytes = logical.iter().map(value_bytes).sum::<usize>() as u64;
            table.append(view.read(node.db)?, logical)?;
            if let Some(process) = rt.query_status() {
                process.add_written(1, bytes);
            }
        }
        Ok(None)
    }
}

/** Return the source values after any correlated prefix, failing on a malformed plan. */
fn clean_source_row(src_row: &[Value], source_width: usize) -> Result<&[Value]> {
    src_row
        .len()
        .checked_sub(source_width)
        .map(|start| &src_row[start..])
        .ok_or_else(|| Error::internal("INSERT source row narrower than source_width"))
}

/** Map source columns and Nested defaults into one complete logical row. */
fn map_row(node: &Insert, src_row: &[Value], n: usize) -> Result<Vec<Value>> {
    let mut vals = Vec::with_capacity(n);
    vals.resize(n, Value::Null);
    match &node.columns {
        Some(map) => {
            for (k, &target) in map.iter().enumerate() {
                let v = src_row.get(k).ok_or_else(|| {
                    Error::internal(
                        "INSERT source row has fewer values than the target column list",
                    )
                })?;
                if target >= n {
                    return Err(Error::internal("INSERT target column index out of range"));
                }
                vals[target] = v.clone();
            }
        }
        None => {
            for (k, slot) in vals.iter_mut().enumerate() {
                let v = src_row.get(k).ok_or_else(|| {
                    Error::internal("INSERT source row has fewer values than the table columns")
                })?;
                *slot = v.clone();
            }
        }
    }
    for fill in &node.nested_fills {
        let len = match vals.get(fill.like) {
            Some(Value::Array(items)) => items.len(),
            _ => 0,
        };
        let slot = vals
            .get_mut(fill.column)
            .ok_or_else(|| Error::internal("INSERT Nested fill column out of range"))?;
        *slot = Value::Array(vec![fill.element.clone(); len].into_boxed_slice());
    }
    Ok(vals)
}
