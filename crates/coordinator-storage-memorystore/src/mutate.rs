/*!
 * `ALTER TABLE ... DELETE|UPDATE` of a `MemoryStore` table: applied at once, block by block, under the
 * table's DML lock. A `DELETE` adds to a block's mask
 * of removed rows; an `UPDATE` makes new columns for the block and shares the others with the block
 * it replaces. A command that reaches no row of a block leaves the block alone.
 */

use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_columns::ColumnBuffer;
use coordinator_storage::{DataCommand, DataProgram, RowExpr};
use coordinator_types::{CastMode, Caster, Error, ErrorCode, Result, Value};
use roaring::RoaringTreemap;

use crate::block::{Block, BlockRef, BlockSchema};
use crate::columns::ColumnSource;
use crate::store::MemTable;
use crate::version::Version;

/**
 * `NOT_FOUND_COLUMN_IN_BLOCK` for a column a block of `schema` does not hold, in the engine's words.
 */
fn not_in_block(name: &str, schema: &BlockSchema) -> Error {
    let message = format!(
        "Not found column {name} in block. There are only columns: {}.",
        schema.names.join(", ")
    );
    Error::new(ErrorCode::NotFoundColumnInBlock, message)
}

/** What a mutation made of one block. */
pub struct Mutated {
    /** The block, as the mutation read it. */
    pub old: BlockRef,
    /** The block with its new columns; `None` when they are the old ones. */
    pub block: Option<Block>,
    /** Every row removed from it now, those removed before included. */
    pub removed: RoaringTreemap,
}

/**
 * What the commands of `program` make of the blocks of `version`, in order; the blocks they
 * reach only.
 *
 * # Errors
 *
 * * `NOT_FOUND_COLUMN_IN_BLOCK` - a command changes a column a block does not hold, as the engine
 *   finds when it puts the new values in the block: `RENAME COLUMN` changes no block.
 * * An expression's evaluation errors, and those of a conversion to the column's type.
 */
pub fn run(table: &MemTable, version: &Version, program: &DataProgram) -> Result<Vec<Mutated>> {
    let mut out = Vec::new();
    for block in version.blocks.iter() {
        if let Some(mutated) = run_block(table, block, program)? {
            out.push(mutated);
        }
    }
    Ok(out)
}

/** A block as the commands before the running one left it. */
struct Working {
    schema: Arc<BlockSchema>,
    columns: Vec<Arc<ColumnBuffer>>,
    rows: u64,
    removed: RoaringTreemap,
}

impl Working {
    /**
     * Where the block gives each column of `reads`, by its position in a row.
     *
     * # Errors
     *
     * As [`ColumnSource::of`].
     */
    fn sources(&self, def: &TableDef, reads: &[usize]) -> Result<Vec<(usize, ColumnSource)>> {
        reads
            .iter()
            .map(|&position| {
                let column = &def.columns[position];
                Ok((
                    position,
                    ColumnSource::of(&self.schema, &column.name, &column.data_type)?,
                ))
            })
            .collect()
    }

    /**
     * Fill `out`, a row of the table, with the values of `sources` in row `row`.
     *
     * # Errors
     *
     * As [`ColumnSource::value`].
     */
    fn read(&self, sources: &[(usize, ColumnSource)], row: u64, out: &mut [Value]) -> Result<()> {
        for (position, source) in sources {
            out[*position] = source.value(&self.columns, row as usize)?;
        }
        Ok(())
    }

    /**
     * The rows in place `predicate` holds for.
     *
     * # Errors
     *
     * The errors of reading the rows and of the expression.
     */
    fn matching(&self, def: &TableDef, predicate: &dyn RowExpr) -> Result<RoaringTreemap> {
        let sources = self.sources(def, predicate.reads())?;
        let mut row = vec![Value::Null; def.columns.len()];
        let mut hits = RoaringTreemap::new();
        for at in 0..self.rows {
            if self.removed.contains(at) {
                continue;
            }
            self.read(&sources, at, &mut row)?;
            if predicate.holds(&row)? {
                hits.insert(at);
            }
        }
        Ok(hits)
    }

    /**
     * Give the rows `hits` the new values of `assignments`, and the generated columns of
     * `derived` their values over the changed row. The columns they change get the type the
     * table gives them; the other rows keep their values.
     *
     * # Errors
     *
     * As [`run`].
     */
    fn update(
        &mut self,
        table: &MemTable,
        def: &TableDef,
        hits: &RoaringTreemap,
        assignments: &[(usize, Arc<dyn RowExpr>)],
        derived: &[(usize, Arc<dyn RowExpr>)],
    ) -> Result<()> {
        let mut targets = Vec::with_capacity(assignments.len() + derived.len());
        let nested: Vec<_> = def
            .nested_groups()
            .into_iter()
            .filter(|group| {
                assignments
                    .iter()
                    .chain(derived)
                    .any(|(position, _)| group.columns.contains(position))
            })
            .collect();
        let mut reads: Vec<usize> = Vec::new();
        reads.extend(
            nested
                .iter()
                .flat_map(|group| group.columns.iter().copied()),
        );
        for (position, expr) in assignments.iter().chain(derived) {
            reads.extend_from_slice(expr.reads());
            let column = &def.columns[*position];
            // Virtual (`ALIAS`) generated columns are evaluated in-row for downstream `REALIZED`
            // expressions, but they are never stored physically in blocks.
            if column.is_virtual_generated() {
                continue;
            }
            let index = self
                .schema
                .index_of(&column.name)
                .ok_or_else(|| not_in_block(&column.name, &self.schema))?;
            targets.push((*position, index));
        }
        reads.sort_unstable();
        reads.dedup();
        let sources = self.sources(def, &reads)?;
        let mut casts = Vec::with_capacity(targets.len());
        let mut buffers = Vec::with_capacity(targets.len());
        for &(position, index) in &targets {
            let ty = &def.columns[position].data_type;
            casts.push(if self.schema.types[index] == *ty {
                None
            } else {
                Some(Caster::new(&self.schema.types[index], ty, CastMode::Cast)?)
            });
            buffers.push(ColumnBuffer::new(ty));
        }
        let mut row = vec![Value::Null; def.columns.len()];
        for at in 0..self.rows {
            if hits.contains(at) {
                self.read(&sources, at, &mut row)?;
                // Every value sees the row as it was, so a swap of two columns swaps them.
                let values = assignments
                    .iter()
                    .map(|(_, expr)| expr.eval(&row))
                    .collect::<Result<Vec<Value>>>()?;
                for ((position, _), value) in assignments.iter().zip(values) {
                    row[*position] = value;
                }
                for (position, expr) in derived {
                    row[*position] = expr.eval(&row)?;
                }
                for group in &nested {
                    group.check_row(&def.columns, &row)?;
                }
                for (buffer, (position, _)) in buffers.iter_mut().zip(&targets) {
                    buffer.push(row[*position].clone())?;
                }
                continue;
            }
            for ((buffer, (_, index)), cast) in buffers.iter_mut().zip(&targets).zip(&casts) {
                match cast {
                    None => buffer.push_from(&self.columns[*index], at as usize)?,
                    Some(cast) => {
                        buffer.push(cast.cast(self.columns[*index].value(at as usize)?)?)?
                    }
                }
            }
        }
        let mut types = self.schema.types.clone();
        for (mut buffer, (position, index)) in buffers.into_iter().zip(targets) {
            buffer.shrink_to_fit();
            self.columns[index] = Arc::new(buffer);
            types[index] = def.columns[position].data_type.clone();
        }
        if types != self.schema.types {
            self.schema = table.schema(&self.schema.names, &types);
        }
        Ok(())
    }
}

/**
 * What the commands of `program` make of `block`; `None` when they reach none of its rows.
 *
 * # Errors
 *
 * As [`run`].
 */
fn run_block(table: &MemTable, block: &BlockRef, program: &DataProgram) -> Result<Option<Mutated>> {
    let def = &*program.def;
    let mut working = Working {
        schema: Arc::clone(&block.block.schema),
        columns: block.block.columns.clone(),
        rows: block.block.rows,
        removed: block.removed.as_deref().cloned().unwrap_or_default(),
    };
    let (mut changed, mut removed) = (false, false);
    for command in &program.commands {
        match command {
            DataCommand::Delete { predicate, .. } => {
                let hits = working.matching(def, &**predicate)?;
                removed |= !hits.is_empty();
                working.removed |= hits;
            }
            DataCommand::Update {
                predicate,
                assignments,
                derived,
                ..
            } => {
                // The engine puts the new values of every block in place, so a block that holds
                // no such stored column fails whether or not a row matches. Virtual (`ALIAS`)
                // generated columns are evaluated in-row only and have no physical block column.
                for (position, _) in assignments.iter().chain(derived) {
                    let column = &def.columns[*position];
                    if column.is_virtual_generated() {
                        continue;
                    }
                    if working.schema.index_of(&column.name).is_none() {
                        return Err(not_in_block(&column.name, &working.schema));
                    }
                }
                let hits = working.matching(def, &**predicate)?;
                if !hits.is_empty() {
                    working.update(table, def, &hits, assignments, derived)?;
                    changed = true;
                }
            }
            DataCommand::Nothing => {}
        }
    }
    if !changed && !removed {
        return Ok(None);
    }
    let Working {
        schema,
        columns,
        removed: mask,
        ..
    } = working;
    let new = changed.then(|| Block::of_shared(block.id(), schema, columns));
    Ok(Some(Mutated {
        old: block.clone(),
        block: new,
        removed: mask,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{ColumnDef, GeneratedColumn, StorageBinding};
    use coordinator_sql::{Expr, Literal};
    use coordinator_types::DataType;

    type EvalFn = Box<dyn Fn(&[Value]) -> Value + Send + Sync>;

    struct FnRowExpr {
        reads: Vec<usize>,
        eval: EvalFn,
    }

    impl RowExpr for FnRowExpr {
        fn eval(&self, row: &[Value]) -> Result<Value> {
            Ok((self.eval)(row))
        }

        fn holds(&self, row: &[Value]) -> Result<bool> {
            Ok(self.eval(row)?.as_u64() == Some(1))
        }

        fn reads(&self) -> &[usize] {
            &self.reads
        }
    }

    fn fn_expr(
        reads: Vec<usize>,
        eval: impl Fn(&[Value]) -> Value + Send + Sync + 'static,
    ) -> Arc<dyn RowExpr> {
        Arc::new(FnRowExpr {
            reads,
            eval: Box::new(eval),
        })
    }

    fn dummy_expr() -> Expr {
        Expr::Literal(Literal::Null)
    }

    #[test]
    fn update_skips_virtual_derived_storage_while_feeding_realized_dependents() {
        let mut virtual_col = ColumnDef::new("v", DataType::Int64);
        virtual_col.generated = Some(GeneratedColumn {
            expr: dummy_expr(),
            stored: false,
        });
        let mut realized_col = ColumnDef::new("m", DataType::Int64);
        realized_col.generated = Some(GeneratedColumn {
            expr: dummy_expr(),
            stored: true,
        });
        let def = Arc::new(TableDef {
            name: "t".into(),
            columns: vec![
                ColumnDef::new("a", DataType::Int64),
                virtual_col,
                realized_col,
            ],
            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        });

        let table = MemTable::default();
        let schema = table.schema(
            &["a".into(), "m".into()],
            &[DataType::Int64, DataType::Int64],
        );
        let mut col_a = ColumnBuffer::new(&DataType::Int64);
        let mut col_m = ColumnBuffer::new(&DataType::Int64);
        for (a, m) in [(1i64, 3i64), (2, 5)] {
            col_a.push(Value::Int64(a)).unwrap();
            col_m.push(Value::Int64(m)).unwrap();
        }
        let mut version = Version::default();
        version.append(schema, vec![col_a, col_m]);

        // UPDATE a = 10 WHERE a = 1; derived = [v := a * 2 (ALIAS), m := v + 1 (REALIZED)].
        let program = DataProgram {
            current_database: "default".into(),
            def: Arc::clone(&def),
            commands: vec![DataCommand::Update {
                predicate: fn_expr(vec![0], |row| {
                    Value::UInt64(u64::from(row[0].as_i64() == Some(1)))
                }),
                assignments: vec![(0, fn_expr(vec![], |_| Value::Int64(10)))],
                derived: vec![
                    (
                        1,
                        fn_expr(vec![0], |row| Value::Int64(row[0].as_i64().unwrap() * 2)),
                    ),
                    (
                        2,
                        fn_expr(vec![1], |row| Value::Int64(row[1].as_i64().unwrap() + 1)),
                    ),
                ],
                lightweight: false,
            }],
        };

        let mutated = run(&table, &version, &program).unwrap();
        assert_eq!(mutated.len(), 1);
        let block = mutated[0].block.as_ref().expect("updated block");
        assert_eq!(block.schema.names, vec!["a", "m"]);
        assert_eq!(block.columns[0].value(0).unwrap(), Value::Int64(10));
        assert_eq!(block.columns[0].value(1).unwrap(), Value::Int64(2));
        assert_eq!(block.columns[1].value(0).unwrap(), Value::Int64(21));
        assert_eq!(block.columns[1].value(1).unwrap(), Value::Int64(5));

        // A missing stored column still fails with NOT_FOUND_COLUMN_IN_BLOCK.
        let mut def_extra = (*def).clone();
        def_extra
            .columns
            .push(ColumnDef::new("extra", DataType::Int64));
        let missing_program = DataProgram {
            current_database: "default".into(),
            def: Arc::new(def_extra),
            commands: vec![DataCommand::Update {
                predicate: fn_expr(vec![], |_| Value::UInt64(0)),
                assignments: vec![(3, fn_expr(vec![], |_| Value::Int64(7)))],
                derived: Vec::new(),
                lightweight: false,
            }],
        };
        let err = run(&table, &version, &missing_program)
            .err()
            .expect("missing stored column must fail");
        assert_eq!(err.error_code(), ErrorCode::NotFoundColumnInBlock);
    }
}
