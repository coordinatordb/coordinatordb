/*!
 * Block comparison operators, logical connectives, NULL tests, and float range helpers.
 */

use super::f64_program::is_pure_non_null_bool;
use super::numeric::{Number, exact_f64_literal, map_uint, number, number_kind, uint_input};
use super::*;

#[inline]
pub(super) fn flip_comparison(op: ComparisonOp) -> ComparisonOp {
    match op {
        ComparisonOp::Equals => ComparisonOp::Equals,
        ComparisonOp::NotEquals => ComparisonOp::NotEquals,
        ComparisonOp::Less => ComparisonOp::Greater,
        ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
        ComparisonOp::Greater => ComparisonOp::Less,
        ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
    }
}
#[inline(always)]
pub(super) fn eval_f64_cmp(v: f64, op: ComparisonOp, t: f64) -> bool {
    match op {
        ComparisonOp::Equals => v == t,
        ComparisonOp::NotEquals => v != t,
        ComparisonOp::Less => v < t,
        ComparisonOp::LessOrEquals => v <= t,
        ComparisonOp::Greater => v > t,
        ComparisonOp::GreaterOrEquals => v >= t,
    }
}
pub(super) fn comparison(
    op: ComparisonOp,
    null_safe: bool,
    call: &Dispatch<CompareSource>,
    left: &Column,
    right: &Column,
    ty: &DataType,
    rows: usize,
) -> Result<Column> {
    let native = (number_kind(left.data_type()).is_some()
        && number_kind(right.data_type()).is_some())
        || (left
            .data_type()
            .remove_low_cardinality_recursive()
            .remove_nullable()
            == &DataType::String
            && right
                .data_type()
                .remove_low_cardinality_recursive()
                .remove_nullable()
                == &DataType::String);
    let collation = call.source().collation.whole;
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && left.data_type() == right.data_type()
        && (number_kind(left.data_type()).is_some()
            || matches!(
                left.data_type(),
                DataType::Decimal {
                    precision: 10..=18,
                    ..
                }
            ))
        && let (Some((a, sa)), Some((b, sb))) = (left.buffer(), right.buffer())
    {
        let (a, b) = (a.view(), b.view());
        if a.nulls.is_none() && b.nulls.is_none() {
            macro_rules! pair_mask {
                ($a:expr, $b:expr) => {{
                    let mask = compare_numeric_columns($a, sa, $b, sb, op, rows);
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
                }};
            }
            match (a.values, b.values) {
                (ColumnView::Float64(x), ColumnView::Float64(y)) => pair_mask!(x, y),
                (ColumnView::UInt64(x), ColumnView::UInt64(y)) => pair_mask!(x, y),
                (ColumnView::Int64(x), ColumnView::Int64(y)) => pair_mask!(x, y),
                _ => {}
            }
        }
    }
    if let Some(output) = compare_dictionaries(null_safe, call, left, right, ty)? {
        return Ok(output);
    }
    if !null_safe {
        if let Some(output) = compare_dictionary_const(left, right, false, ty, call)? {
            return Ok(output);
        }
        if let Some(output) = compare_dictionary_const(right, left, true, ty, call)? {
            return Ok(output);
        }
        if let Some(output) = compare_const(left, right, false, op, collation, ty)? {
            return Ok(output);
        }
        if let Some(output) = compare_const(right, left, true, op, collation, ty)? {
            return Ok(output);
        }
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        if left.is_null(row) || right.is_null(row) {
            if null_safe {
                let same = left.is_null(row) && right.is_null(row);
                output.push_u64(u64::from(same == (op == ComparisonOp::Equals)))?;
            } else {
                output.push_default();
            }
            continue;
        }
        let value = if native {
            let ordering = match (number(left, row), number(right, row)) {
                (Some(a), Some(b)) => compare_numeric(a, b),
                _ => Some(compare_bytes(
                    left.as_bytes(row).unwrap_or_default(),
                    right.as_bytes(row).unwrap_or_default(),
                    collation,
                )),
            };
            holds(op, ordering)
        } else {
            let values = [left.value(row)?, right.value(row)?];
            let value = call.apply(&values)?;
            if null_safe {
                value.as_u64().unwrap_or_default() != 0
            } else {
                output.push(value)?;
                continue;
            }
        };
        output.push_u64(u64::from(value))?;
    }
    Ok(Column::new(Arc::new(output)))
}

/** Dispatch once per pair of numeric columns and compare contiguous ranges in place. */
fn compare_numeric_columns<T: PartialOrd>(
    left: &[T],
    ls: &RowSelection,
    right: &[T],
    rs: &RowSelection,
    op: ComparisonOp,
    rows: usize,
) -> Vec<u8> {
    fn range(selection: &RowSelection, rows: usize) -> Option<std::ops::Range<usize>> {
        match selection {
            RowSelection::All => Some(0..rows),
            RowSelection::Range { start, end } => Some(*start as usize..*end as usize),
            RowSelection::Indices(_) => None,
        }
    }
    let contiguous = range(ls, rows).zip(range(rs, rows));
    macro_rules! compare {
        ($op:tt) => {
            if let Some((a, b)) = contiguous {
                left[a].iter().zip(&right[b]).map(|(x,y)| u8::from(x $op y)).collect()
            } else {
                (0..rows).map(|i| u8::from(left[ls.source_row(i)] $op right[rs.source_row(i)])).collect()
            }
        };
    }
    match op {
        ComparisonOp::Equals => compare!(==),
        ComparisonOp::NotEquals => compare!(!=),
        ComparisonOp::Less => compare!(<),
        ComparisonOp::Greater => compare!(>),
        ComparisonOp::LessOrEquals => compare!(<=),
        ComparisonOp::GreaterOrEquals => compare!(>=),
    }
}

fn compare_dictionaries(
    null_safe: bool,
    call: &Dispatch<CompareSource>,
    left: &Column,
    right: &Column,
    ty: &DataType,
) -> Result<Option<Column>> {
    let (Some((left_buffer, left_selection)), Some((right_buffer, right_selection))) =
        (left.buffer(), right.buffer())
    else {
        return Ok(None);
    };
    let (
        ColumnView::Dictionary {
            codes: left_codes, ..
        },
        ColumnView::Dictionary {
            codes: right_codes, ..
        },
    ) = (left_buffer.view().values, right_buffer.view().values)
    else {
        return Ok(None);
    };
    let mut results = std::collections::HashMap::<(usize, usize), Value>::new();
    let mut evaluate = |left_source: usize, right_source: usize| -> Result<Value> {
        let key = (left_codes.get(left_source), right_codes.get(right_source));
        if let Some(value) = results.get(&key) {
            return Ok(value.clone());
        }
        let left = Column::new(Arc::clone(left_buffer))
            .selected(RowSelection::indices(vec![left_source as u32]));
        let right = Column::new(Arc::clone(right_buffer))
            .selected(RowSelection::indices(vec![right_source as u32]));
        let value = if left.is_null(0) || right.is_null(0) {
            if null_safe {
                let same = left.is_null(0) && right.is_null(0);
                Value::UInt64(u64::from(
                    same == (call.source().op == ComparisonOp::Equals),
                ))
            } else {
                Value::Null
            }
        } else {
            let value = call.apply(&[left.value(0)?, right.value(0)?])?;
            if null_safe {
                Value::UInt64(u64::from(value.as_u64().unwrap_or_default() != 0))
            } else {
                value
            }
        };
        results.insert(key, value.clone());
        Ok(value)
    };
    let rows = left_selection.len(codes_len(left_codes));
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let left_source = left_selection.source_row(row);
        let right_source = right_selection.source_row(row);
        output.push(evaluate(left_source, right_source)?)?;
    }
    Ok(Some(Column::new(Arc::new(output))))
}

fn compare_dictionary_const(
    column: &Column,
    literal: &Column,
    reverse: bool,
    ty: &DataType,
    call: &Dispatch<CompareSource>,
) -> Result<Option<Column>> {
    let Some(literal) = literal.constant_value() else {
        return Ok(None);
    };
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    let ColumnView::Dictionary { codes, .. } = view.values else {
        return Ok(None);
    };
    let mut first = Vec::<Option<u32>>::new();
    for source in 0..codes_len(codes) {
        let code = codes.get(source);
        if first.len() <= code {
            first.resize(code + 1, None);
        }
        first[code].get_or_insert(source as u32);
    }
    let mut results = Vec::with_capacity(first.len());
    for source in &first {
        let Some(source) = source else {
            results.push(Value::Null);
            continue;
        };
        let key = Column::new(Arc::clone(buffer))
            .selected(RowSelection::indices(vec![*source]))
            .value(0)?;
        let args = if reverse {
            [literal.clone(), key]
        } else {
            [key, literal.clone()]
        };
        results.push(call.apply(&args)?);
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(selection.len(codes_len(codes)));
    let mut visit =
        |source: usize| -> Result<()> { output.push(results[codes.get(source)].clone()) };
    match selection {
        RowSelection::All => {
            for source in 0..codes_len(codes) {
                visit(source)?;
            }
        }
        RowSelection::Range { start, end } => {
            for source in *start..*end {
                visit(source as usize)?;
            }
        }
        RowSelection::Indices(indices) => {
            for &source in indices.iter() {
                visit(source as usize)?;
            }
        }
    }
    Ok(Some(Column::new(Arc::new(output))))
}

fn codes_len(codes: coordinator_columns::CodesView<'_>) -> usize {
    match codes {
        coordinator_columns::CodesView::U8(values) => values.len(),
        coordinator_columns::CodesView::U16(values) => values.len(),
        coordinator_columns::CodesView::U32(values) => values.len(),
        coordinator_columns::CodesView::U64(values) => values.len(),
    }
}
/** Compare a short list of integral literals in one pass over an unsigned column.
 * Only pure equality terms qualify, so all other OR arms keep their lazy evaluation. */
pub(super) fn unsigned_or_mask(expr: &EvalExpr, block: &Block) -> Option<Vec<u8>> {
    const MAX_KEYS: usize = 8;
    fn collect(
        expr: &EvalExpr,
        keys: &mut [u64; MAX_KEYS],
        len: &mut usize,
        depth: usize,
    ) -> Option<usize> {
        if *len == MAX_KEYS || depth > MAX_KEYS {
            return None;
        }
        if let EvalExpr::Or(left, right) = expr {
            let column = collect(left, keys, len, depth + 1)?;
            return (collect(right, keys, len, depth + 1)? == column).then_some(column);
        }
        let EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            left,
            right,
            call,
        } = expr
        else {
            return None;
        };
        let (column, literal, side) = match (left.as_ref(), right.as_ref()) {
            (EvalExpr::Column(column), EvalExpr::Literal(value)) => (*column, value, 0),
            (EvalExpr::Literal(value), EvalExpr::Column(column)) => (*column, value, 1),
            _ => return None,
        };
        if !matches!(
            call.arg_types()[side],
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        ) || !call.arg_types()[1 - side].is_integer()
        {
            return None;
        }
        keys[*len] = match literal {
            Value::UInt64(value) => *value,
            Value::Int64(value) => u64::try_from(*value).ok()?,
            _ => return None,
        };
        *len += 1;
        Some(column)
    }
    let mut keys = [0; MAX_KEYS];
    let mut len = 0;
    let register = collect(expr, &mut keys, &mut len, 0)?;
    let column = block.column(register).ok()?;
    let input = uint_input(column)?;
    if len <= 4 {
        // Repeating an existing key lets the dense loop compare four lanes without
        // a per-row search or a special marker that could collide with a real key.
        let first = keys[0];
        keys[len..4].fill(first);
        let [a, b, c, d, ..] = keys;
        Some(map_uint(input, column.len(), |v| {
            u8::from((v == a) | (v == b) | (v == c) | (v == d))
        }))
    } else {
        Some(map_uint(input, column.len(), |v| {
            u8::from(keys[..len].contains(&v))
        }))
    }
}

/** Exact inclusive bounds for two ordered comparisons on one non-null Float64
 * column. Advancing an open endpoint by one representable value preserves NaNs,
 * signed zeros and values immediately adjacent to the bound. */
pub fn float_range(expr: &EvalExpr) -> Option<(usize, f64, f64)> {
    let EvalExpr::And(left, right) = expr else {
        return None;
    };
    float_bounds(left, right)
}

pub(super) fn float_bounds(left: &EvalExpr, right: &EvalExpr) -> Option<(usize, f64, f64)> {
    fn bound(expr: &EvalExpr) -> Option<(usize, bool, f64)> {
        use ComparisonOp::{Greater, GreaterOrEquals, Less, LessOrEquals};
        let EvalExpr::Compare {
            op,
            call,
            left,
            right,
            null_safe: false,
        } = expr
        else {
            return None;
        };
        let (register, literal, reversed) = match (left.as_ref(), right.as_ref()) {
            (EvalExpr::Column(i), EvalExpr::Literal(v))
                if call.arg_types()[0] == DataType::Float64 =>
            {
                (*i, v, false)
            }
            (EvalExpr::Literal(v), EvalExpr::Column(i))
                if call.arg_types()[1] == DataType::Float64 =>
            {
                (*i, v, true)
            }
            _ => return None,
        };
        let literal_type = call.arg_types()[usize::from(!reversed)].remove_nullable();
        if *literal_type != DataType::Float64 && !literal_type.is_integer() {
            return None;
        }
        let limit = exact_f64_literal(literal)?;
        if !limit.is_finite() || !matches!(op, Greater | GreaterOrEquals | Less | LessOrEquals) {
            return None;
        }
        let lower = matches!(op, Greater | GreaterOrEquals) != reversed;
        let inclusive = matches!(op, GreaterOrEquals | LessOrEquals);
        let endpoint = match (inclusive, lower) {
            (true, _) => limit,
            (false, true) => limit.next_up(),
            (false, false) => limit.next_down(),
        };
        Some((register, lower, endpoint))
    }
    let (a, lower, x) = bound(left)?;
    let (b, other_lower, y) = bound(right)?;
    if a != b || lower == other_lower {
        return None;
    }
    Some(if lower { (a, x, y) } else { (a, y, x) })
}

fn compare_const(
    column: &Column,
    literal: &Column,
    reverse: bool,
    op: ComparisonOp,
    collation: coordinator_types::Collation,
    ty: &DataType,
) -> Result<Option<Column>> {
    let literal_type = literal.data_type().remove_nullable();
    let Some(literal) = literal.constant_value() else {
        return Ok(None);
    };
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    if column.data_type() == &DataType::String
        && literal_type == &DataType::String
        && matches!(ty.remove_nullable(), DataType::Bool | DataType::UInt8)
        && let Some(literal) = literal.as_bytes()
        && let Some(mask) = column.map_string_cycles(|_, bytes| {
            let order = compare_bytes(bytes, literal, collation);
            Ok(u8::from(holds(
                op,
                Some(if reverse { order.reverse() } else { order }),
            )))
        })?
    {
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, mask,
        )?))));
    }
    let plain_int_literal = literal_type.is_integer() || matches!(literal_type, DataType::Bool);
    let plain_num_literal = plain_int_literal
        || matches!(
            literal_type,
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
        );
    let view = buffer.view();
    let column_type = column.data_type().remove_nullable();
    let output = match (column_type, view.values) {
        // Equal decimal scales put both mantissas in the same units.
        (
            DataType::Decimal {
                precision: 10..=18,
                scale,
            },
            ColumnView::Int64(values),
        ) if matches!(literal_type, DataType::Decimal { scale: other, .. } if scale == other) => {
            literal
                .as_i64()
                .map(|v| compare_dense(values, v, selection, view.nulls, reverse, op, ty))
        }
        (DataType::UInt8, ColumnView::UInt8(values)) if plain_int_literal => literal
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::UInt16, ColumnView::UInt16(values)) if plain_int_literal => literal
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Date, ColumnView::UInt16(values))
            if literal_type == &DataType::Date || plain_int_literal =>
        {
            literal
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::UInt32, ColumnView::UInt32(values)) if plain_int_literal => literal
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::DateTime(_), ColumnView::UInt32(values))
            if matches!(literal_type, DataType::DateTime(_)) || plain_int_literal =>
        {
            literal
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::IPv4, ColumnView::UInt32(values)) if literal_type == &DataType::IPv4 => literal
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::UInt64, ColumnView::UInt64(values)) if plain_int_literal => literal
            .as_u64()
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Int8, ColumnView::Int8(values)) if plain_int_literal => literal
            .as_i64()
            .and_then(|v| i8::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Enum8(_), ColumnView::Int8(values))
            if literal_type == column_type || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i8::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Int16, ColumnView::Int16(values)) if plain_int_literal => literal
            .as_i64()
            .and_then(|v| i16::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Enum16(_), ColumnView::Int16(values))
            if literal_type == column_type || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i16::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Int32, ColumnView::Int32(values)) if plain_int_literal => literal
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Date32, ColumnView::Int32(values))
            if literal_type == &DataType::Date32 || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Time, ColumnView::Int32(values))
            if literal_type == &DataType::Time || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Int64, ColumnView::Int64(values)) if plain_int_literal => literal
            .as_i64()
            .or_else(|| literal.as_u64().and_then(|v| i64::try_from(v).ok()))
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::DateTime64(scale, _), ColumnView::Int64(values)) if matches!(literal_type, DataType::DateTime64(other, _) if other == scale) => {
            literal.as_i64().map(|literal| {
                compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
            })
        }
        (DataType::Time64(scale), ColumnView::Int64(values)) if matches!(literal_type, DataType::Time64(other) if other == scale) => {
            literal.as_i64().map(|literal| {
                compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
            })
        }
        (DataType::Interval(kind), ColumnView::Int64(values))
            if matches!(literal_type, DataType::Interval(other) if other == kind)
                || plain_int_literal =>
        {
            literal
                .as_i64()
                .or_else(|| literal.as_u64().and_then(|v| i64::try_from(v).ok()))
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Float32, ColumnView::Float32(values)) if plain_num_literal => {
            exact_f64_literal(literal)
                .filter(|&v| (v as f32) as f64 == v)
                .map(|literal| {
                    compare_dense(
                        values,
                        literal as f32,
                        selection,
                        view.nulls,
                        reverse,
                        op,
                        ty,
                    )
                })
        }
        (DataType::Float64, ColumnView::Float64(values)) if plain_num_literal => {
            exact_f64_literal(literal).map(|literal| {
                compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
            })
        }
        (DataType::String, values @ ColumnView::Strings { .. })
            if literal_type == &DataType::String =>
        {
            literal.as_bytes().map(|literal| {
                compare_string_const(
                    values,
                    buffer.len(),
                    selection,
                    view.nulls,
                    literal,
                    collation,
                    reverse,
                    op,
                    ty,
                )
            })
        }
        _ => None,
    };
    output.transpose()
}

/** Compare a dense string column against a literal without materializing a `Value` per row. */
#[allow(clippy::too_many_arguments)]
fn compare_string_const(
    values: ColumnView<'_>,
    source_rows: usize,
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    literal: &[u8],
    collation: coordinator_types::Collation,
    reverse: bool,
    op: ComparisonOp,
    ty: &DataType,
) -> Result<Column> {
    let evaluate = |source: usize| {
        let ordering = compare_bytes(
            values.as_bytes(source).unwrap_or_default(),
            literal,
            collation,
        );
        let ordering = if reverse {
            ordering.reverse()
        } else {
            ordering
        };
        holds(op, Some(ordering))
    };
    if nulls.is_none() && matches!(ty, DataType::Bool | DataType::UInt8) {
        let mut mask = Vec::with_capacity(selection.len(source_rows));
        match selection {
            RowSelection::All => {
                for source in 0..source_rows {
                    mask.push(u8::from(evaluate(source)));
                }
            }
            RowSelection::Range { start, end } => {
                for source in *start..*end {
                    mask.push(u8::from(evaluate(source as usize)));
                }
            }
            RowSelection::Indices(indices) => {
                for &source in indices.iter() {
                    mask.push(u8::from(evaluate(source as usize)));
                }
            }
        }
        return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(selection.len(source_rows));
    let mut visit = |source: usize| -> Result<()> {
        if nulls.is_some_and(|nulls| nulls[source] != 0) {
            output.push_default();
            return Ok(());
        }
        output.push_u64(u64::from(evaluate(source)))?;
        Ok(())
    };
    match selection {
        RowSelection::All => {
            for source in 0..source_rows {
                visit(source)?;
            }
        }
        RowSelection::Range { start, end } => {
            for source in *start..*end {
                visit(source as usize)?;
            }
        }
        RowSelection::Indices(indices) => {
            for &source in indices.iter() {
                visit(source as usize)?;
            }
        }
    }
    Ok(Column::new(Arc::new(output)))
}

fn compare_dense<T: PartialOrd>(
    values: &[T],
    literal: T,
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    reverse: bool,
    op: ComparisonOp,
    ty: &DataType,
) -> Result<Column> {
    if (nulls.is_none() || ty.is_nullable())
        && matches!(ty.remove_nullable(), DataType::Bool | DataType::UInt8)
    {
        let op = if reverse {
            match op {
                ComparisonOp::Less => ComparisonOp::Greater,
                ComparisonOp::Greater => ComparisonOp::Less,
                ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
                other => other,
            }
        } else {
            op
        };
        let output = match op {
            ComparisonOp::Equals => {
                dense_mask(values, &literal, selection, |left, right| left == right)
            }
            ComparisonOp::NotEquals => {
                dense_mask(values, &literal, selection, |left, right| left != right)
            }
            ComparisonOp::Less => {
                dense_mask(values, &literal, selection, |left, right| left < right)
            }
            ComparisonOp::Greater => {
                dense_mask(values, &literal, selection, |left, right| left > right)
            }
            ComparisonOp::LessOrEquals => {
                dense_mask(values, &literal, selection, |left, right| left <= right)
            }
            ComparisonOp::GreaterOrEquals => {
                dense_mask(values, &literal, selection, |left, right| left >= right)
            }
        };
        let result = if let Some(flags) = nulls {
            let selected = match selection {
                RowSelection::All => flags.to_vec(),
                RowSelection::Range { start, end } => {
                    flags[*start as usize..*end as usize].to_vec()
                }
                RowSelection::Indices(rows) => rows.iter().map(|&i| flags[i as usize]).collect(),
            };
            ColumnBuffer::from_u8(ty.remove_nullable(), output)?.with_numeric_nulls(selected)?
        } else {
            ColumnBuffer::from_u8(ty, output)?
        };
        return Ok(Column::new(Arc::new(result)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(selection.len(values.len()));
    let mut visit = |source: usize| -> Result<()> {
        if nulls.is_some_and(|nulls| nulls[source] != 0) {
            output.push_default();
            return Ok(());
        }
        let ordering = values[source].partial_cmp(&literal);
        let ordering = if reverse {
            ordering.map(Ordering::reverse)
        } else {
            ordering
        };
        output.push_u64(u64::from(holds(op, ordering)))?;
        Ok(())
    };
    match selection {
        RowSelection::All => {
            for source in 0..values.len() {
                visit(source)?;
            }
        }
        RowSelection::Range { start, end } => {
            for source in *start..*end {
                visit(source as usize)?;
            }
        }
        RowSelection::Indices(indices) => {
            for &source in indices.iter() {
                visit(source as usize)?;
            }
        }
    }
    Ok(Column::new(Arc::new(output)))
}

/** Evaluate one comparison operator over a dense input without per-row Ordering. */
fn dense_mask<T: PartialOrd>(
    values: &[T],
    literal: &T,
    selection: &RowSelection,
    compare: impl Fn(&T, &T) -> bool,
) -> Vec<u8> {
    let mask = |v: &T| u8::from(compare(v, literal));
    match selection {
        RowSelection::All => values.iter().map(mask).collect(),
        RowSelection::Range { start, end } => values[*start as usize..*end as usize]
            .iter()
            .map(mask)
            .collect(),
        RowSelection::Indices(indices) => indices
            .iter()
            .map(|&row| mask(&values[row as usize]))
            .collect(),
    }
}

fn compare_numeric(a: Number, b: Number) -> Option<Ordering> {
    match (a, b) {
        (Number::Unsigned(a), Number::Unsigned(b)) => Some(a.cmp(&b)),
        (Number::Signed(a), Number::Signed(b)) => Some(a.cmp(&b)),
        (Number::Unsigned(a), Number::Signed(b)) => Some(if b < 0 {
            Ordering::Greater
        } else {
            a.cmp(&(b as u64))
        }),
        (Number::Signed(a), Number::Unsigned(b)) => Some(if a < 0 {
            Ordering::Less
        } else {
            (a as u64).cmp(&b)
        }),
        (Number::Float(a), Number::Float(b)) => a.partial_cmp(&b),
        (Number::Signed(a), Number::Float(b)) => compare_signed_float(a, b),
        (Number::Unsigned(a), Number::Float(b)) => compare_unsigned_float(a, b),
        (Number::Float(a), Number::Signed(b)) => compare_signed_float(b, a).map(Ordering::reverse),
        (Number::Float(a), Number::Unsigned(b)) => {
            compare_unsigned_float(b, a).map(Ordering::reverse)
        }
    }
}

fn compare_signed_float(value: i64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    if float >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    if float < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    let whole = float.trunc();
    Some(match value.cmp(&(whole as i64)) {
        Ordering::Equal if float > whole => Ordering::Less,
        Ordering::Equal if float < whole => Ordering::Greater,
        ordering => ordering,
    })
}

fn compare_unsigned_float(value: u64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    if float >= 18_446_744_073_709_551_616.0 {
        return Some(Ordering::Less);
    }
    if float < 0.0 {
        return Some(Ordering::Greater);
    }
    let whole = float.trunc();
    Some(match value.cmp(&(whole as u64)) {
        Ordering::Equal if float > whole => Ordering::Less,
        Ordering::Equal if float < whole => Ordering::Greater,
        ordering => ordering,
    })
}

pub(super) fn holds(op: ComparisonOp, ordering: Option<Ordering>) -> bool {
    match op {
        ComparisonOp::Equals => ordering == Some(Ordering::Equal),
        ComparisonOp::NotEquals => ordering != Some(Ordering::Equal),
        ComparisonOp::Less => ordering == Some(Ordering::Less),
        ComparisonOp::Greater => ordering == Some(Ordering::Greater),
        ComparisonOp::LessOrEquals => matches!(ordering, Some(Ordering::Less | Ordering::Equal)),
        ComparisonOp::GreaterOrEquals => {
            matches!(ordering, Some(Ordering::Greater | Ordering::Equal))
        }
    }
}
pub(super) fn connective(
    or: bool,
    left: &EvalExpr,
    right: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let left_expr = left;
    let Ok(left_type) = expression_type(left, block) else {
        let fallback_expr = if or {
            EvalExpr::Or(Box::new(left.clone()), Box::new(right.clone()))
        } else {
            EvalExpr::And(Box::new(left.clone()), Box::new(right.clone()))
        };
        return eval_fallback(&fallback_expr, ty, block, ctx);
    };
    let left = eval_block(left, &left_type, block, ctx)?;
    // A uniform comparison needs no row map. On a neutral block the right
    // predicate already produces the canonical SQL truth values.
    if matches!(ty, DataType::Bool | DataType::UInt8) && block.rows() != 0 {
        let uniform = if left.constant_value().is_some() {
            left.truth(0)
        } else if let Some((buffer, selection)) = left.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::UInt8(bytes) = view.values
            && let Some(mask) = selection.contiguous(bytes)
        {
            let first = mask[0] != 0;
            let same = if first {
                !mask.contains(&0)
            } else {
                mask.iter().all(|&v| v == 0)
            };
            same.then_some(first)
        } else {
            None
        };
        if let Some(value) = uniform {
            if value == or {
                return Ok(Column::constant(
                    ty.clone(),
                    Value::UInt64(u64::from(value)),
                    block.rows(),
                ));
            }
            if matches!(
                right,
                EvalExpr::Compare { .. } | EvalExpr::And(..) | EvalExpr::Or(..)
            ) && expression_type(right, block)? == *ty
            {
                return eval_block(right, ty, block, ctx);
            }
        }
        // When both arms are dense non-null byte masks and the right arm is pure and
        // infallible, evaluate `right` contiguously and bitwise-combine masks instead of
        // scattering through `RowSelection::Indices` and `truths()`.
        if is_pure_non_null_bool(right, block)
            && let Some((buffer, selection)) = left.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::UInt8(bytes) = view.values
            && let Some(l_mask) = selection.contiguous(bytes)
        {
            let sample_len = l_mask.len().min(64);
            let sample_true = l_mask[..sample_len].iter().filter(|&&b| b != 0).count();
            let dense_beneficial = if or {
                sample_true * 4 <= sample_len * 3
            } else {
                sample_true * 4 >= sample_len
            };
            if dense_beneficial {
                let right_type = expression_type(right, block)?;
                let right_col = eval_block(right, &right_type, block, ctx)?;
                if let Some((rbuf, rsel)) = right_col.buffer()
                    && let rview = rbuf.view()
                    && rview.nulls.is_none()
                    && let ColumnView::UInt8(rbytes) = rview.values
                    && let Some(r_mask) = rsel.contiguous(rbytes)
                {
                    let combined: Vec<u8> = if or {
                        l_mask
                            .iter()
                            .zip(r_mask)
                            .map(|(&a, &b)| u8::from((a != 0) | (b != 0)))
                            .collect()
                    } else {
                        l_mask
                            .iter()
                            .zip(r_mask)
                            .map(|(&a, &b)| u8::from((a != 0) & (b != 0)))
                            .collect()
                    };
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, combined)?)));
                }
            }
        }
    }
    let mut truths = left.truths();
    let decisive = if or { Some(true) } else { Some(false) };
    let pending = truths
        .iter()
        .enumerate()
        .filter(|(_, truth)| **truth != decisive)
        .map(|(row, _)| row as u32)
        .collect::<Vec<_>>();
    if !pending.is_empty() {
        let Ok(right_type) = expression_type(right, block) else {
            let fallback_expr = if or {
                EvalExpr::Or(Box::new(left_expr.clone()), Box::new(right.clone()))
            } else {
                EvalExpr::And(Box::new(left_expr.clone()), Box::new(right.clone()))
            };
            return eval_fallback(&fallback_expr, ty, block, ctx);
        };
        let pending: Arc<[u32]> = pending.into();
        let selected = block.selected(RowSelection::indices(Arc::clone(&pending)))?;
        let right = eval_block(right, &right_type, &selected, ctx)?;
        let right_truths = right.truths();
        for (position, &row) in pending.iter().enumerate() {
            let value = right_truths[position];
            truths[row as usize] = if or {
                or3(truths[row as usize], value)
            } else {
                and3(truths[row as usize], value)
            };
        }
    }
    if matches!(ty, DataType::Bool | DataType::UInt8) {
        let flags = truths
            .into_iter()
            .map(|truth| u8::from(truth == Some(true)))
            .collect();
        return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, flags)?)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(block.rows());
    for truth in truths {
        push_truth(&mut output, truth)?;
    }
    Ok(Column::new(Arc::new(output)))
}

pub(super) fn logic(op: LogicalOp, args: &[Column], ty: &DataType, rows: usize) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let value = match op {
            LogicalOp::And => args.iter().map(|arg| arg.truth(row)).fold(Some(true), and3),
            LogicalOp::Or => args.iter().map(|arg| arg.truth(row)).fold(Some(false), or3),
            LogicalOp::Xor => args.iter().try_fold(false, |state, arg| {
                arg.truth(row).map(|truth| state ^ truth)
            }),
            LogicalOp::Not => args[0].truth(row).map(|truth| !truth),
        };
        push_truth(&mut output, value)?;
    }
    Ok(Column::new(Arc::new(output)))
}

pub(super) fn null_test(column: &Column, negated: bool, ty: &DataType) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(column.len());
    for row in 0..column.len() {
        output.push_u64(u64::from(column.is_null(row) != negated))?;
    }
    Ok(Column::new(Arc::new(output)))
}

pub(super) fn push_truth(output: &mut ColumnBuffer, truth: Option<bool>) -> Result<()> {
    match truth {
        Some(value) => output.push_u64(u64::from(value)),
        None => {
            output.push_default();
            Ok(())
        }
    }
}
