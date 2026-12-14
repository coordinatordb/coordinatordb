/*!
 * Aggregate functions for building and combining 64-bit Roaring [`DataType::Bitmap`] values:
 *
 * - `bitmap_agg(x)` — collects non-negative integers (`UInt8..64`, `Int8..64`) into a `Bitmap`
 * - `bitmap_union_agg(b)` / `bitmap_union(b)` — unions `Bitmap` values into a `Bitmap`
 * - `bitmap_union_count(b)` — computes exact cardinality of the union of `Bitmap` values (`UInt64`)
 * - `bitmap_intersect_agg(b)` — intersects `Bitmap` values into a `Bitmap`
 * - `bitmap_xor_agg(b)` — symmetric difference across `Bitmap` values (`Bitmap`)
 *
 * Accumulators hold a copy-on-write [`BitmapValue`] so `finalize` is O(1) and safe to call
 * repeatedly in running window frames without mutating or draining the group state.
 * All five aggregates support mergeable binary states (`write_state`/`merge_state`),
 * in-memory parallel merges (`merge_local`), native block stepping (`step_block`),
 * disk spill, 2-phase distributed DAG aggregation (`merges_in_any_order = true`), and all
 * aggregate combinators (`-If`, `-Distinct`, `-State`, `-Merge`, `-MergeState`).
 */

use std::any::Any;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{BitmapValue, Collation, DataType, Error, ErrorCode, Result, Value};
use roaring::RoaringTreemap;

use super::state::{read_flag, read_var_uint, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};
use crate::selection::for_each_selected;

/** State serialization version tag for bitmap aggregate accumulators. */
const STATE_VERSION: u8 = 1;

/** Register all bitmap aggregate functions into `reg`. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("bitmap_agg", Arity::Exact(1), Arc::new(BitmapBuildAgg));
    let union: Arc<dyn AggregateFunction> = Arc::new(BitmapCombineAgg {
        op: CombineOp::Union,
        count_only: false,
    });
    reg.add_aggregate("bitmap_union_agg", Arity::Exact(1), Arc::clone(&union));
    reg.add_aggregate("bitmap_union", Arity::Exact(1), union);
    reg.add_aggregate(
        "bitmap_union_count",
        Arity::Exact(1),
        Arc::new(BitmapCombineAgg {
            op: CombineOp::Union,
            count_only: true,
        }),
    );
    reg.add_aggregate(
        "bitmap_intersect_agg",
        Arity::Exact(1),
        Arc::new(BitmapCombineAgg {
            op: CombineOp::Intersect,
            count_only: false,
        }),
    );
    reg.add_aggregate(
        "bitmap_xor_agg",
        Arity::Exact(1),
        Arc::new(BitmapCombineAgg {
            op: CombineOp::Xor,
            count_only: false,
        }),
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CombineOp {
    Union,
    Intersect,
    Xor,
}

#[derive(Debug)]
struct BitmapBuildAgg;

impl AggregateFunction for BitmapBuildAgg {
    fn bind(&self, name: &str, args: &[DataType], _collation: Collation) -> Result<BoundAggregate> {
        let fn_name = name.to_owned();
        super::bind_skipping_nulls_legacy(args, |types| {
            let signed = match &types[0] {
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => false,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => true,
                other => {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "Illegal type {other} of argument of aggregate function {fn_name}: expected 8..64-bit integer"
                        ),
                    ));
                }
            };
            Ok((DataType::Bitmap, Arc::new(BitmapBuildKernel { signed })))
        })
    }

    fn merges_in_any_order(&self, _args: &[DataType], _collation: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct BitmapBuildKernel {
    signed: bool,
}

impl AggregateKernel for BitmapBuildKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(BitmapBuildAcc {
            signed: self.signed,
            bitmap: BitmapValue::empty(),
        })
    }
}

struct BitmapBuildAcc {
    signed: bool,
    bitmap: BitmapValue,
}

impl AggregateAccumulator for BitmapBuildAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if other.bitmap.is_empty() {
            return true;
        }
        if self.bitmap.is_empty() {
            self.bitmap = std::mem::take(&mut other.bitmap);
        } else {
            *self.bitmap.make_mut() |= other.bitmap.as_treemap();
            other.bitmap = BitmapValue::empty();
        }
        true
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        let id = if self.signed {
            let n = args[0].as_i64().unwrap_or(0);
            if n < 0 {
                return Err(Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    format!("bitmap_agg cannot insert negative integer {n}"),
                ));
            }
            n as u64
        } else {
            args[0].as_u64().unwrap_or(0)
        };
        self.bitmap.make_mut().insert(id);
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        let Some(col) = args.first() else {
            return Ok(());
        };
        if let Column::Buffer { values, selection } = col {
            let view = values.view();
            if view.nulls.is_none() {
                let map = self.bitmap.make_mut();
                match view.values {
                    ColumnView::UInt8(v) => {
                        for_each_selected(values.len(), selection, |r| {
                            map.insert(u64::from(v[r]));
                        });
                        return Ok(());
                    }
                    ColumnView::UInt16(v) => {
                        for_each_selected(values.len(), selection, |r| {
                            map.insert(u64::from(v[r]));
                        });
                        return Ok(());
                    }
                    ColumnView::UInt32(v) => {
                        for_each_selected(values.len(), selection, |r| {
                            map.insert(u64::from(v[r]));
                        });
                        return Ok(());
                    }
                    ColumnView::UInt64(v) => {
                        for_each_selected(values.len(), selection, |r| {
                            map.insert(v[r]);
                        });
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }
        self.step_rows(args, ctx)
    }

    fn step_many(&mut self, n: usize, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        if n > 0 {
            self.step(args, ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Bitmap(self.bitmap.clone()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_bitmap_state(out, true, self.bitmap.as_treemap());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let (_, other) = read_bitmap_state(input)?;
        if !other.is_empty() {
            if self.bitmap.is_empty() {
                self.bitmap = BitmapValue::from_treemap(other);
            } else {
                *self.bitmap.make_mut() |= other;
            }
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.bitmap.memory_bytes()
    }
}

#[derive(Debug)]
struct BitmapCombineAgg {
    op: CombineOp,
    count_only: bool,
}

impl AggregateFunction for BitmapCombineAgg {
    fn bind(&self, name: &str, args: &[DataType], _collation: Collation) -> Result<BoundAggregate> {
        let fn_name = name.to_owned();
        let op = self.op;
        let count_only = self.count_only;
        super::bind_skipping_nulls_legacy(args, |types| {
            if types[0] != DataType::Bitmap {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    format!(
                        "Illegal type {} of argument of aggregate function {fn_name}: expected Bitmap",
                        types[0]
                    ),
                ));
            }
            let ret = if count_only {
                DataType::UInt64
            } else {
                DataType::Bitmap
            };
            Ok((ret, Arc::new(BitmapCombineKernel { op, count_only })))
        })
    }

    fn merges_in_any_order(&self, _args: &[DataType], _collation: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct BitmapCombineKernel {
    op: CombineOp,
    count_only: bool,
}

impl AggregateKernel for BitmapCombineKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(BitmapCombineAcc {
            op: self.op,
            count_only: self.count_only,
            initialized: false,
            bitmap: BitmapValue::empty(),
        })
    }
}

struct BitmapCombineAcc {
    op: CombineOp,
    count_only: bool,
    initialized: bool,
    bitmap: BitmapValue,
}

impl BitmapCombineAcc {
    fn combine_ref(&mut self, incoming: &BitmapValue) {
        match self.op {
            CombineOp::Union => {
                self.initialized = true;
                if incoming.is_empty() {
                    return;
                }
                if self.bitmap.is_empty() {
                    self.bitmap = incoming.clone();
                } else {
                    *self.bitmap.make_mut() |= incoming.as_treemap();
                }
            }
            CombineOp::Intersect => {
                if !self.initialized {
                    self.initialized = true;
                    self.bitmap = incoming.clone();
                } else if !self.bitmap.is_empty() {
                    if incoming.is_empty() {
                        self.bitmap = BitmapValue::empty();
                    } else {
                        *self.bitmap.make_mut() &= incoming.as_treemap();
                        if self.bitmap.is_empty() {
                            self.bitmap = BitmapValue::empty();
                        }
                    }
                }
            }
            CombineOp::Xor => {
                self.initialized = true;
                if incoming.is_empty() {
                    return;
                }
                if self.bitmap.is_empty() {
                    self.bitmap = incoming.clone();
                } else {
                    *self.bitmap.make_mut() ^= incoming.as_treemap();
                    if self.bitmap.is_empty() {
                        self.bitmap = BitmapValue::empty();
                    }
                }
            }
        }
    }

    fn combine_owned(&mut self, incoming: RoaringTreemap) {
        match self.op {
            CombineOp::Union => {
                self.initialized = true;
                if incoming.is_empty() {
                    return;
                }
                if self.bitmap.is_empty() {
                    self.bitmap = BitmapValue::from_treemap(incoming);
                } else {
                    *self.bitmap.make_mut() |= incoming;
                }
            }
            CombineOp::Intersect => {
                if !self.initialized {
                    self.initialized = true;
                    self.bitmap = BitmapValue::from_treemap(incoming);
                } else if !self.bitmap.is_empty() {
                    if incoming.is_empty() {
                        self.bitmap = BitmapValue::empty();
                    } else {
                        *self.bitmap.make_mut() &= incoming;
                        if self.bitmap.is_empty() {
                            self.bitmap = BitmapValue::empty();
                        }
                    }
                }
            }
            CombineOp::Xor => {
                self.initialized = true;
                if incoming.is_empty() {
                    return;
                }
                if self.bitmap.is_empty() {
                    self.bitmap = BitmapValue::from_treemap(incoming);
                } else {
                    *self.bitmap.make_mut() ^= incoming;
                    if self.bitmap.is_empty() {
                        self.bitmap = BitmapValue::empty();
                    }
                }
            }
        }
    }
}

impl AggregateAccumulator for BitmapCombineAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if !other.initialized {
            return true;
        }
        let incoming = std::mem::take(&mut other.bitmap);
        other.initialized = false;
        self.combine_ref(&incoming);
        true
    }

    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        let Some(bm) = args[0].as_bitmap() else {
            return Err(Error::internal(
                "bitmap combine aggregate received non-Bitmap value",
            ));
        };
        self.combine_ref(bm);
        Ok(())
    }

    fn step_many(&mut self, n: usize, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        if n == 0 {
            return Ok(());
        }
        match self.op {
            CombineOp::Union | CombineOp::Intersect => self.step(args, ctx),
            CombineOp::Xor => {
                if n % 2 == 1 {
                    self.step(args, ctx)
                } else {
                    self.initialized = true;
                    Ok(())
                }
            }
        }
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        if self.count_only {
            Ok(Value::UInt64(self.bitmap.len()))
        } else {
            Ok(Value::Bitmap(self.bitmap.clone()))
        }
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_bitmap_state(out, self.initialized, self.bitmap.as_treemap());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let (other_init, other) = read_bitmap_state(input)?;
        if other_init {
            self.combine_owned(other);
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.bitmap.memory_bytes()
    }
}

fn write_bitmap_state(out: &mut Vec<u8>, initialized: bool, map: &RoaringTreemap) {
    out.push(STATE_VERSION);
    out.push(u8::from(initialized));
    if !initialized || map.is_empty() {
        write_var_uint(0, out);
        return;
    }
    let size = map.serialized_size();
    write_var_uint(size as u64, out);
    out.reserve(size);
    map.serialize_into(&mut *out)
        .expect("serializing RoaringTreemap state into Vec<u8>");
}

fn read_bitmap_state(input: &mut &[u8]) -> Result<(bool, RoaringTreemap)> {
    let Some((&version, rest)) = input.split_first() else {
        return Err(Error::new(
            ErrorCode::FormatError,
            "Truncated bitmap aggregate state header",
        ));
    };
    *input = rest;
    if version != STATE_VERSION {
        return Err(Error::new(
            ErrorCode::FormatError,
            format!("Unsupported bitmap aggregate state version {version}"),
        ));
    }
    let initialized = read_flag(input, "bitmap initialized flag")?;
    let len = read_var_uint(input)?;
    let len = usize::try_from(len).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            format!("Bitmap aggregate state length {len} is out of range"),
        )
    })?;
    if input.len() < len {
        return Err(Error::new(
            ErrorCode::FormatError,
            "Truncated bitmap aggregate state payload",
        ));
    }
    let payload = &input[..len];
    *input = &input[len..];
    if !initialized || payload.is_empty() {
        return Ok((initialized, RoaringTreemap::new()));
    }
    let bm = BitmapValue::from_bytes(payload)?;
    Ok((true, bm.as_treemap().clone()))
}
