/*!
 * `Unpivot` — expand columns into rows `[pass_through..., name_col: String, value_cols...]`.
 *
 * The native block cursor emits one zero-copy output [`Block`] per `(input_block, entry)`:
 * pass-through columns and uncast value columns share their underlying [`ColumnBuffer`]
 * via [`Arc`] and a [`RowSelection`], and the label column is a constant [`Column`].
 */

use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, RowSelection};
use coordinator_plan::Unpivot;
use coordinator_types::{DataType, Result, Row, Value};

use crate::executor::{BlockCursor, RowCursor};
use crate::runtime::Runtime;

/** Build the output [`BlockSchema`] of an [`Unpivot`] node. */
pub(crate) fn schema(node: &Unpivot) -> Arc<BlockSchema> {
    let mut types = Vec::with_capacity(node.pass_through_types.len() + 1 + node.value_types.len());
    types.extend(node.pass_through_types.iter().cloned());
    types.push(DataType::String);
    types.extend(node.value_types.iter().cloned());
    Arc::new(BlockSchema::new(types))
}

/** Build a native block cursor for [`Unpivot`]. */
pub(crate) fn block_unpivot<'e>(
    node: &'e Unpivot,
    input: Box<dyn BlockCursor + 'e>,
) -> Box<dyn BlockCursor + 'e> {
    Box::new(BlockUnpivotCursor {
        node,
        input,
        schema: schema(node),
        current_block: None,
        next_entry: 0,
    })
}

/** Build a row-cursor fallback for [`Unpivot`] (e.g. correlated subqueries). */
pub(crate) fn unpivot<'e>(
    node: &'e Unpivot,
    input: Box<dyn RowCursor + 'e>,
) -> Box<dyn RowCursor + 'e> {
    Box::new(UnpivotRowCursor {
        node,
        input,
        current_row: None,
        next_entry: 0,
    })
}

/** Block-oriented `UNPIVOT` cursor (ADR 0003). */
struct BlockUnpivotCursor<'e> {
    node: &'e Unpivot,
    input: Box<dyn BlockCursor + 'e>,
    schema: Arc<BlockSchema>,
    current_block: Option<Block>,
    next_entry: usize,
}

impl BlockCursor for BlockUnpivotCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        loop {
            rt.check_deadline()?;
            if self.current_block.is_none() || self.next_entry >= self.node.entries.len() {
                let Some(block) = self.input.next_block(rt)? else {
                    self.current_block = None;
                    return Ok(None);
                };
                if block.rows() == 0 {
                    continue;
                }
                self.current_block = Some(block);
                self.next_entry = 0;
            }

            let entry_idx = self.next_entry;
            self.next_entry += 1;
            let entry = &self.node.entries[entry_idx];
            let block = self.current_block.as_ref().expect("current block set");
            let in_rows = block.rows();

            // Under `EXCLUDE NULLS`, keep only rows where at least one source value column
            // for this entry is non-NULL.
            let src_cols: Vec<&Column> = entry
                .sources
                .iter()
                .map(|&(reg, _)| block.column(reg))
                .collect::<Result<_>>()?;
            let (selection, out_rows): (Option<RowSelection>, usize) = if self.node.include_nulls {
                (None, in_rows)
            } else {
                let mut keep = Vec::with_capacity(in_rows);
                for row in 0..in_rows {
                    let any_non_null = src_cols.iter().any(|c| !c.is_null(row));
                    if any_non_null {
                        keep.push(row as u32);
                    }
                }
                if keep.is_empty() {
                    continue;
                }
                if keep.len() == in_rows {
                    (None, in_rows)
                } else {
                    let len = keep.len();
                    (Some(RowSelection::indices(keep)), len)
                }
            };

            let mut columns: Vec<Option<Column>> = Vec::with_capacity(self.schema.len());
            for &reg in &self.node.pass_through {
                let col = block.column(reg)?;
                let out_col = match &selection {
                    Some(sel) => col.selected(sel.clone()),
                    None => col.clone(),
                };
                columns.push(Some(out_col));
            }
            columns.push(Some(Column::constant(
                DataType::String,
                Value::string(&entry.label),
                out_rows,
            )));
            for ((src_col, (_, caster)), target_ty) in src_cols
                .into_iter()
                .zip(&entry.sources)
                .zip(&self.node.value_types)
            {
                let selected_col = match &selection {
                    Some(sel) => src_col.selected(sel.clone()),
                    None => src_col.clone(),
                };
                let out_col = match caster {
                    None => selected_col,
                    Some(caster) => {
                        let mut buf = ColumnBuffer::new(target_ty);
                        buf.reserve(out_rows);
                        for row in 0..out_rows {
                            let val = selected_col.value(row)?;
                            buf.push(caster.cast(val)?)?;
                        }
                        Column::new(Arc::new(buf))
                    }
                };
                columns.push(Some(out_col));
            }

            return Ok(Some(Block::new(
                Arc::clone(&self.schema),
                columns,
                out_rows,
            )?));
        }
    }
}

/** Row-cursor fallback for [`Unpivot`]. */
struct UnpivotRowCursor<'e> {
    node: &'e Unpivot,
    input: Box<dyn RowCursor + 'e>,
    current_row: Option<Row>,
    next_entry: usize,
}

impl RowCursor for UnpivotRowCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        loop {
            rt.check_deadline()?;
            if self.current_row.is_none() || self.next_entry >= self.node.entries.len() {
                let Some(row) = self.input.next_row(rt)? else {
                    self.current_row = None;
                    return Ok(None);
                };
                self.current_row = Some(row);
                self.next_entry = 0;
            }
            let entry_idx = self.next_entry;
            self.next_entry += 1;
            let entry = &self.node.entries[entry_idx];
            let row = self.current_row.as_ref().expect("current row set");

            if !self.node.include_nulls
                && entry
                    .sources
                    .iter()
                    .all(|&(reg, _)| matches!(row.get(reg), None | Some(Value::Null)))
            {
                continue;
            }

            let mut out =
                Vec::with_capacity(self.node.pass_through.len() + 1 + entry.sources.len());
            for &reg in &self.node.pass_through {
                out.push(row[reg].clone());
            }
            out.push(Value::string(&entry.label));
            for (src_reg, caster) in &entry.sources {
                let val = row[*src_reg].clone();
                let val = match caster {
                    Some(c) => c.cast(val)?,
                    None => val,
                };
                out.push(val);
            }
            return Ok(Some(out));
        }
    }
}
