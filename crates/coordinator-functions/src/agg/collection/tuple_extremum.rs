/*! Grouped argMin and argMax over tuple keys. Retain only the winning value and key. */

use super::ArgExtremumKernel;
use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{FnContext, GroupAggregate, TupleExtremum};
use coordinator_types::{
    Collation, DataType, Error, NullOrder, Result, TupleDef, Value, compare_bytes, compare_values,
    value_bytes,
};
use std::cmp::Ordering;
use std::sync::Arc;

pub(super) struct Groups {
    tuple: Arc<TupleDef>,
    key: DataType,
    value: DataType,
    nullable: bool,
    collation: Collation,
    nulls: NullOrder,
    wins: Ordering,
    best: Vec<Option<(Value, Value)>>,
    bytes: usize,
}

impl Groups {
    pub(super) fn new(kernel: &ArgExtremumKernel, tuple: Arc<TupleDef>) -> Self {
        Self {
            tuple,
            key: kernel.key.clone(),
            value: kernel.value.clone(),
            nullable: kernel.nullable,
            collation: kernel.collation,
            nulls: if kernel.max {
                NullOrder::Least
            } else {
                NullOrder::Greatest
            },
            wins: if kernel.max {
                Ordering::Greater
            } else {
                Ordering::Less
            },
            best: Vec::new(),
            bytes: 0,
        }
    }

    fn replace(&mut self, group: usize, value: Value, key: Value) {
        let heap = |v: &Value, k: &Value| value_bytes(v) + value_bytes(k) - 2 * size_of::<Value>();
        self.bytes += heap(&value, &key);
        if let Some((old_value, old_key)) = self.best[group].replace((value, key)) {
            self.bytes -= heap(&old_value, &old_key);
        }
    }

    fn wins(&self, group: usize, key: &Value) -> bool {
        self.best[group].as_ref().is_none_or(|(_, previous)| {
            compare_values(&self.key, key, previous, self.nulls, self.collation) == self.wins
        })
    }

    /** Borrow primitive fields while comparing. Complex and nullable values use
     * the same typed ordering as a stored tuple. */
    fn compare_field(
        &self,
        column: &Column,
        row: usize,
        ty: &DataType,
        previous: &Value,
    ) -> Result<Ordering> {
        if !ty.holds_null() {
            let order = match previous {
                Value::UInt64(n) => column.as_u64(row).map(|v| v.cmp(n)),
                Value::Int64(n) => column.as_i64(row).map(|v| v.cmp(n)),
                Value::Float64(n) => column.as_f64(row).and_then(|v| v.partial_cmp(n)),
                Value::String(bytes) if ty.base() == &DataType::String => column
                    .as_bytes(row)
                    .map(|v| compare_bytes(v, bytes, self.collation)),
                _ => None,
            };
            if let Some(order) = order {
                return Ok(order);
            }
        }
        Ok(compare_values(
            ty,
            &column.value(row)?,
            previous,
            self.nulls,
            self.collation,
        ))
    }
    /** A strict loss on the leading field decides the tuple. Ties and unordered
     * floats still follow the full typed comparison. */
    fn step_rows(
        &mut self,
        ids: &[u32],
        values: &Column,
        fields: &[Column],
        loses: impl Fn(usize, &Value) -> bool,
    ) -> Result<()> {
        for (row, &id) in ids.iter().enumerate() {
            let group = id as usize;
            let previous = self.best[group].as_ref();
            if let Some((_, Value::Tuple(previous))) = previous
                && previous.first().is_some_and(|value| loses(row, value))
            {
                continue;
            }
            if values.is_null(row) {
                continue;
            }
            if let Some((_, Value::Tuple(previous))) = previous {
                let mut order = Ordering::Equal;
                for ((column, ty), previous) in
                    fields.iter().zip(&self.tuple.elements).zip(previous)
                {
                    order = self.compare_field(column, row, ty, previous)?;
                    if !order.is_eq() {
                        break;
                    }
                }
                if order != self.wins {
                    continue;
                }
            }
            let key = fields
                .iter()
                .map(|field| field.value(row))
                .collect::<Result<Vec<_>>>()?;
            self.replace(
                group,
                values.value(row)?,
                Value::Tuple(key.into_boxed_slice()),
            );
        }
        Ok(())
    }
}

impl TupleExtremum for Groups {
    fn step_fields(&mut self, ids: &[u32], values: &Column, fields: &[Column]) -> Result<()> {
        let losing = self.wins.reverse();
        if let Some((buffer, selection)) = fields.first().and_then(Column::buffer) {
            let view = buffer.view();
            if view.nulls.is_none() {
                macro_rules! leading {
                    ($input:expr, $kind:ident, $convert:expr) => {
                        if let Some(input) = selection.contiguous($input) {
                            return self.step_rows(ids, values, fields, |row, previous| {
                                matches!(previous, Value::$kind(best) if $convert(input[row]).partial_cmp(best) == Some(losing))
                            });
                        }
                    };
                }
                match view.values {
                    ColumnView::Float64(v) => leading!(v, Float64, f64::from),
                    ColumnView::UInt64(v) => leading!(v, UInt64, u64::from),
                    ColumnView::UInt32(v) => leading!(v, UInt64, u64::from),
                    _ => {}
                }
            }
        }
        self.step_rows(ids, values, fields, |_, _| false)
    }
}

impl GroupAggregate for Groups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn tuple_extremum(&mut self) -> Option<&mut dyn TupleExtremum> {
        Some(self)
    }
    fn groups(&self) -> usize {
        self.best.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.best.resize_with(self.best.len() + count, || None);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        for (row, &id) in ids.iter().enumerate() {
            if args[0].is_null(row) || args[1].is_null(row) {
                continue;
            }
            let key = args[1].value(row)?;
            if self.wins(id as usize, &key) {
                self.replace(id as usize, args[0].value(row)?, key);
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("tuple extremum group state types differ"))?;
        for &(from, to) in pairs {
            if let Some((value, key)) = &other.best[from as usize]
                && self.wins(to as usize, key)
            {
                self.replace(to as usize, value.clone(), key.clone());
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(match &self.best[group] {
            Some((value, _)) => value.clone(),
            None if self.nullable => Value::Null,
            None => self.value.default_value(),
        })
    }

    fn heap_bytes(&self) -> usize {
        self.best.capacity() * size_of::<Option<(Value, Value)>>() + self.bytes
    }
}
