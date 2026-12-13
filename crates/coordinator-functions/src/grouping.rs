/*!
 * Vectorized lookup table for SQL `GROUPING(col, ...)` over the internal `__grouping_id: UInt64`
 * register emitted by multi-set `PlanNode::Aggregate`.
 */

use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer, ColumnView};
use coordinator_expr::{BoundScalar, FnContext, ScalarFunction, ScalarKernel};
use coordinator_types::{ArgType, Collation, DataType, Error, Result, Value};

/**
 * Maps each internal `__grouping_id` (`0..values.len()`) to the precomputed SQL
 * `GROUPING(e_0, ..., e_{m-1})` bitmask (`UInt64`).
 *
 * The planner builds one `GroupingLookup` per `GROUPING(...)` invocation whose value
 * varies across grouping sets (a call whose value is identical in every set folds to a
 * constant `EvalExpr::Literal`).
 */
#[derive(Debug, Clone)]
pub struct GroupingLookup {
    values: Arc<[u64]>,
}

impl GroupingLookup {
    /**
     * Construct a lookup table indexed by `__grouping_id`.
     *
     * # Arguments
     *
     * * `values` - Precomputed `GROUPING(...)` bitmask for each grouping set `0..M`.
     */
    pub fn new(values: Vec<u64>) -> Self {
        Self {
            values: values.into(),
        }
    }

    /** Bind directly into a ready-to-use `(Arc<dyn ScalarFunction>, Arc<dyn ScalarKernel>)`. */
    pub fn bind_parts(values: Vec<u64>) -> (Arc<dyn ScalarFunction>, Arc<dyn ScalarKernel>) {
        let lookup = Arc::new(Self::new(values));
        (lookup.clone(), lookup)
    }

    #[inline]
    fn map_id(&self, id: u64) -> Result<u64> {
        self.values.get(id as usize).copied().ok_or_else(|| {
            Error::internal(format!(
                "__grouping_id {id} out of range for grouping lookup of length {}",
                self.values.len()
            ))
        })
    }
}

impl ScalarFunction for GroupingLookup {
    fn bind(
        &self,
        _name: &str,
        _args: &[ArgType<'_>],
        _collation: Collation,
    ) -> Result<BoundScalar> {
        Ok(BoundScalar {
            return_type: DataType::UInt64,
            kernel: Arc::new(self.clone()),
        })
    }
}

impl ScalarKernel for GroupingLookup {
    fn result_type(&self) -> Option<&DataType> {
        Some(&DataType::UInt64)
    }

    fn call(&self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
        let id = args
            .first()
            .and_then(Value::as_u64)
            .ok_or_else(|| Error::internal("grouping lookup expects UInt64 __grouping_id"))?;
        Ok(Value::UInt64(self.map_id(id)?))
    }

    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        _ty: &DataType,
        _ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        let Some(column) = args.first() else {
            return Err(Error::internal(
                "grouping lookup expects UInt64 __grouping_id argument",
            ));
        };
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if view.nulls.is_none()
                && let ColumnView::UInt64(ids) = view.values
            {
                let mut out = Vec::with_capacity(rows);
                if let Some(dense) = selection.contiguous(ids) {
                    for &id in dense {
                        out.push(self.map_id(id)?);
                    }
                } else {
                    for row in 0..rows {
                        let id = ids[selection.source_row(row)];
                        out.push(self.map_id(id)?);
                    }
                }
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u64(out))));
            }
        }
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let id = column
                .as_u64(row)
                .ok_or_else(|| Error::internal("grouping lookup expects UInt64 __grouping_id"))?;
            out.push(self.map_id(id)?);
        }
        Ok(Column::new(Arc::new(ColumnBuffer::from_u64(out))))
    }
}
