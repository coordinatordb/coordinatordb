use super::*;

/** Count predicate matches directly on the component columns of a fixed Float64
 * array. For adjacent differences the first element is zero, including for NaN inputs. */
pub(super) fn predicate(expr: &EvalExpr, ty: &DataType, block: &Block) -> Result<Option<Column>> {
    let EvalExpr::HigherOrderFunc {
        kernel,
        args,
        lambdas,
        ..
    } = expr
    else {
        return Ok(None);
    };
    let ([arg], [lambda]) = (args.as_slice(), lambdas.as_slice()) else {
        return Ok(None);
    };
    let Some((name, _, _)) = kernel.signature() else {
        return Ok(None);
    };
    let all = name == "array_all";
    if lambda.parameters != 1
        || !lambda.deterministic
        || !matches!(
            (name, ty),
            ("array_all" | "array_any", DataType::UInt8) | ("array_count", DataType::UInt32)
        )
    {
        return Ok(None);
    }
    let (items, difference) = match arg {
        EvalExpr::Array(items) => (items, false),
        EvalExpr::Func { kernel, args, .. }
            if kernel
                .signature()
                .is_some_and(|(n, _, _)| n == "array_adjacent_differences") =>
        {
            let [EvalExpr::Array(items)] = args.as_slice() else {
                return Ok(None);
            };
            (items, true)
        }
        _ => return Ok(None),
    };
    let comparison = |expr: &EvalExpr| {
        let EvalExpr::Compare {
            op,
            left,
            right,
            call,
            null_safe: false,
        } = expr
        else {
            return None;
        };
        let (EvalExpr::Column(r), EvalExpr::Literal(value)) = (left.as_ref(), right.as_ref())
        else {
            return None;
        };
        if *r != lambda.parameter_base
            || call.arg_types()[0] != DataType::Float64
            || number_kind(&call.arg_types()[1]).is_none()
        {
            return None;
        }
        Some((*op, exact_f64_literal(value)?))
    };
    let (first, other) = match &lambda.body {
        EvalExpr::And(left, right) | EvalExpr::Or(left, right) => {
            let (Some(first), Some(second)) = (comparison(left), comparison(right)) else {
                return Ok(None);
            };
            (
                first,
                Some((matches!(&lambda.body, EvalExpr::Or(..)), second)),
            )
        }
        body => {
            let Some(first) = comparison(body) else {
                return Ok(None);
            };
            (first, None)
        }
    };
    let Some(columns) = floats(items, block) else {
        return Ok(None);
    };
    #[inline]
    fn cmp_f64(op: ComparisonOp, value: f64, bound: f64) -> bool {
        match op {
            ComparisonOp::Equals => value == bound,
            ComparisonOp::NotEquals => value != bound,
            ComparisonOp::Less => value < bound,
            ComparisonOp::LessOrEquals => value <= bound,
            ComparisonOp::Greater => value > bound,
            ComparisonOp::GreaterOrEquals => value >= bound,
        }
    }
    let matches = |value: f64| {
        let first_ok = cmp_f64(first.0, value, first.1);
        match other {
            Some((true, (op, bound))) => first_ok || cmp_f64(op, value, bound),
            Some((false, (op, bound))) => first_ok && cmp_f64(op, value, bound),
            None => first_ok,
        }
    };
    if !difference && *ty == DataType::UInt8 {
        let mut mask = vec![u8::from(all); block.rows()];
        if all {
            for values in &columns {
                for (m, &value) in mask.iter_mut().zip(*values) {
                    *m &= u8::from(matches(value));
                }
            }
        } else {
            for values in &columns {
                for (m, &value) in mask.iter_mut().zip(*values) {
                    *m |= u8::from(matches(value));
                }
            }
        }
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, mask,
        )?))));
    }
    let mut counts = vec![0u32; block.rows()];
    if difference {
        if !columns.is_empty() && matches(0.0) {
            counts.fill(1);
        }
        for pair in columns.windows(2) {
            for ((n, &a), &b) in counts.iter_mut().zip(pair[0]).zip(pair[1]) {
                *n += u32::from(matches(b - a));
            }
        }
    } else {
        for values in &columns {
            for (n, &value) in counts.iter_mut().zip(*values) {
                *n += u32::from(matches(value));
            }
        }
    }
    let output = if *ty == DataType::UInt32 {
        ColumnBuffer::from_u32(ty, counts)?
    } else {
        let mask = counts
            .into_iter()
            .map(|n| {
                u8::from(if all {
                    n as usize == items.len()
                } else {
                    n != 0
                })
            })
            .collect();
        ColumnBuffer::from_u8(ty, mask)?
    };
    Ok(Some(Column::new(Arc::new(output))))
}

/** Reduce a constructed array from its component columns. No row owns a temporary array. */
pub(super) fn reduce(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some((name, types, _)) = kernel.signature() else {
        return Ok(None);
    };
    match (name, args) {
        ("array_element", [EvalExpr::Array(items), index]) if *ty == DataType::Float64 => {
            let [_, index_type] = types else {
                return Ok(None);
            };
            let Some(columns) = floats(items, block) else {
                return Ok(None);
            };
            if !matches!(
                number_kind(index_type),
                Some(NumberKind::Unsigned | NumberKind::Signed)
            ) || index_type.holds_null()
            {
                return Ok(None);
            }
            let indices = eval_block(index, index_type, block, ctx)?;
            let len = columns.len();
            let rows = block.rows();
            let mut values = Vec::with_capacity(rows);
            macro_rules! gather_unsigned {
                ($slice:expr, $sel:expr) => {
                    if let Some(dense) = $sel.contiguous($slice) {
                        for (row, &idx) in dense.iter().enumerate() {
                            let i = idx as usize;
                            values.push(if i >= 1 && i <= len {
                                columns[i - 1][row]
                            } else {
                                0.0
                            });
                        }
                    } else {
                        for row in 0..rows {
                            let i = $slice[$sel.source_row(row)] as usize;
                            values.push(if i >= 1 && i <= len {
                                columns[i - 1][row]
                            } else {
                                0.0
                            });
                        }
                    }
                };
            }
            macro_rules! gather_signed {
                ($slice:expr, $sel:expr) => {{
                    let len_i64 = len as i64;
                    if let Some(dense) = $sel.contiguous($slice) {
                        for (row, &idx) in dense.iter().enumerate() {
                            let raw = idx as i64;
                            let pos = if raw < 0 { len_i64 + raw } else { raw - 1 };
                            values.push(if pos >= 0 && pos < len_i64 {
                                columns[pos as usize][row]
                            } else {
                                0.0
                            });
                        }
                    } else {
                        for row in 0..rows {
                            let raw = $slice[$sel.source_row(row)] as i64;
                            let pos = if raw < 0 { len_i64 + raw } else { raw - 1 };
                            values.push(if pos >= 0 && pos < len_i64 {
                                columns[pos as usize][row]
                            } else {
                                0.0
                            });
                        }
                    }
                }};
            }
            match &indices {
                Column::Buffer {
                    values: buf,
                    selection,
                } if buf.view().nulls.is_none() => match buf.view().values {
                    ColumnView::UInt8(s) => gather_unsigned!(s, selection),
                    ColumnView::UInt16(s) => gather_unsigned!(s, selection),
                    ColumnView::UInt32(s) => gather_unsigned!(s, selection),
                    ColumnView::UInt64(s) => gather_unsigned!(s, selection),
                    ColumnView::Int8(s) => gather_signed!(s, selection),
                    ColumnView::Int16(s) => gather_signed!(s, selection),
                    ColumnView::Int32(s) => gather_signed!(s, selection),
                    ColumnView::Int64(s) => gather_signed!(s, selection),
                    _ => return Ok(None),
                },
                _ => {
                    let length = len as i128;
                    let unsigned = number_kind(index_type) == Some(NumberKind::Unsigned);
                    for row in 0..rows {
                        let index = if unsigned {
                            i128::from(indices.as_u64(row).expect("unsigned array index"))
                        } else {
                            i128::from(indices.as_i64(row).expect("signed array index"))
                        };
                        let position = if index < 0 { length + index } else { index - 1 };
                        values.push(
                            usize::try_from(position)
                                .ok()
                                .and_then(|i| columns.get(i))
                                .map_or(0.0, |column| column[row]),
                        );
                    }
                }
            }
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(values)))))
        }
        (
            "array_sum",
            [
                EvalExpr::Func {
                    kernel: slice,
                    args,
                    ..
                },
            ],
        ) if *ty == DataType::Float64
            && slice
                .signature()
                .is_some_and(|(name, _, _)| name == "array_slice") =>
        {
            let [
                EvalExpr::Func {
                    kernel: sort, args, ..
                },
                EvalExpr::Literal(offset),
                EvalExpr::Literal(length),
            ] = args.as_slice()
            else {
                return Ok(None);
            };
            let [EvalExpr::Array(items)] = args.as_slice() else {
                return Ok(None);
            };
            let Some((name @ ("array_sort" | "array_sort_descending"), _, _)) = sort.signature()
            else {
                return Ok(None);
            };
            let positive = |v: &Value| {
                v.as_u64()
                    .or_else(|| u64::try_from(v.as_i64()?).ok())
                    .and_then(|v| usize::try_from(v).ok())
            };
            let (Some(start), Some(length)) = (
                positive(offset).and_then(|i| i.checked_sub(1)),
                positive(length),
            ) else {
                return Ok(None);
            };
            let Some(columns) = floats(items, block) else {
                return Ok(None);
            };
            let start = start.min(items.len());
            let end = start.saturating_add(length).min(items.len());
            let descending = name == "array_sort_descending";
            let mut scratch = vec![0.0; columns.len()];
            let values = (0..block.rows())
                .map(|row| {
                    for (dst, column) in scratch.iter_mut().zip(&columns) {
                        *dst = column[row];
                    }
                    // Both directions put NaNs last; equal elements keep their input order.
                    scratch.sort_by(|a, b| match a.partial_cmp(b) {
                        Some(order) if descending => order.reverse(),
                        Some(order) => order,
                        None => a.is_nan().cmp(&b.is_nan()),
                    });
                    scratch[start..end]
                        .iter()
                        .fold(0.0, |sum, &value| sum + value)
                })
                .collect();
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(values)))))
        }
        ("l2_distance", [EvalExpr::Array(items), reference])
            if *ty == DataType::Float64
                && types
                    .iter()
                    .all(|t| matches!(t, DataType::Array(e) if **e == DataType::Float64)) =>
        {
            let Some(reference) = constants(reference, Value::as_f64) else {
                return Ok(None);
            };
            let Some(columns) = floats(items, block) else {
                return Ok(None);
            };
            if columns.len() != reference.len() {
                return Ok(None);
            }
            let mut squared = vec![0.0; block.rows()];
            for (column, target) in columns.iter().zip(reference) {
                for (sum, &value) in squared.iter_mut().zip(*column) {
                    let delta = value - target;
                    *sum += delta * delta;
                }
            }
            for value in &mut squared {
                *value = value.sqrt();
            }
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(squared)))))
        }
        (
            "array_element",
            [
                EvalExpr::Func {
                    kernel: sort,
                    args: arrays,
                    ..
                },
                EvalExpr::Literal(index),
            ],
        ) if *ty == DataType::Float64
            && sort.signature().is_some_and(|(n, _, _)| n == "array_sort") =>
        {
            let [EvalExpr::Array(items)] = arrays.as_slice() else {
                return Ok(None);
            };
            let Some(rank) = index
                .as_u64()
                .and_then(|i| i.checked_sub(1))
                .and_then(|i| usize::try_from(i).ok())
                .filter(|&i| i < items.len())
            else {
                return Ok(None);
            };
            let Some(columns) = floats(items, block) else {
                return Ok(None);
            };
            let selected = match rank {
                0 => Some(lowest_rank::<1>(&columns, block.rows())),
                1 => Some(lowest_rank::<2>(&columns, block.rows())),
                2 => Some(lowest_rank::<3>(&columns, block.rows())),
                3 => Some(lowest_rank::<4>(&columns, block.rows())),
                _ => None,
            };
            if let Some(values) = selected {
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(values)))));
            }
            let mut scratch = vec![0.0; columns.len()];
            let mut output = Vec::with_capacity(block.rows());
            for row in 0..block.rows() {
                for (v, column) in scratch.iter_mut().zip(&columns) {
                    *v = column[row];
                }
                // Stable sorting preserves the input order of signed zeroes and NaNs.
                scratch.sort_by(|a, b| {
                    a.partial_cmp(b)
                        .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
                });
                output.push(scratch[rank]);
            }
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))))
        }
        (
            "length",
            [
                EvalExpr::Func {
                    kernel: intersection,
                    args: arrays,
                    ..
                },
            ],
        ) if *ty == DataType::UInt64 => {
            if let Some(("array_distinct", [DataType::Array(element)], _)) =
                intersection.signature()
                && **element == DataType::Float64
                && let [EvalExpr::Array(items)] = arrays.as_slice()
                && items.len() <= 8
                && items.iter().all(pure_numeric_input)
            {
                let columns = items
                    .iter()
                    .map(|expr| eval_block(expr, element, block, ctx))
                    .collect::<Result<Vec<_>>>()?;
                // Value equality for floating array elements includes the sign of
                // zero and the NaN payload. Compare their original bits.
                let count = |row: usize, get: &dyn Fn(usize, usize) -> u64| {
                    let mut seen = [0u64; 8];
                    let mut count = 0;
                    for index in 0..columns.len() {
                        let bits = get(index, row);
                        if !seen[..count].contains(&bits) {
                            seen[count] = bits;
                            count += 1;
                        }
                    }
                    count as u64
                };
                let dense = columns.iter().map(dense_f64).collect::<Option<Vec<_>>>();
                let counts = if let Some(slices) = dense {
                    if let [a, b, c] = slices.as_slice() {
                        a.iter()
                            .zip(*b)
                            .zip(*c)
                            .map(|((&a, &b), &c)| {
                                let (a, b, c) = (a.to_bits(), b.to_bits(), c.to_bits());
                                1 + u64::from(b != a) + u64::from(c != a && c != b)
                            })
                            .collect()
                    } else {
                        (0..block.rows())
                            .map(|r| count(r, &|i, r| slices[i][r].to_bits()))
                            .collect()
                    }
                } else {
                    (0..block.rows())
                        .map(|r| {
                            count(r, &|i, r| {
                                columns[i]
                                    .as_f64(r)
                                    .expect("non-null Float64 array element")
                                    .to_bits()
                            })
                        })
                        .collect()
                };
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(counts)))));
            }
            let Some(("array_intersect", types, _)) = intersection.signature() else {
                return Ok(None);
            };
            let [EvalExpr::Array(items), reference] = arrays.as_slice() else {
                return Ok(None);
            };
            let [DataType::Array(left_ty), DataType::Array(right_ty)] = types else {
                return Ok(None);
            };
            let unsigned = |ty: &DataType| {
                matches!(
                    ty,
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                )
            };
            if !unsigned(left_ty)
                || !unsigned(right_ty)
                || left_ty.number_size() > right_ty.number_size()
            {
                return Ok(None);
            }
            if !items.iter().all(|item| {
                matches!(item, EvalExpr::Column(_) | EvalExpr::Literal(_))
                    || matches!(item, EvalExpr::Arith { op: ArithmeticOp::Modulo, left, right, .. }
                    if matches!(left.as_ref(), EvalExpr::Column(_))
                    && matches!(right.as_ref(), EvalExpr::Literal(Value::UInt64(n)) if *n != 0))
            }) {
                return Ok(None);
            }
            let Some(reference) = constants(reference, Value::as_u64) else {
                return Ok(None);
            };
            let Some(mask) = reference
                .iter()
                .try_fold(0u64, |mask, &v| (v < 64).then(|| mask | (1 << v)))
            else {
                return Ok(None);
            };
            let mut matches = vec![0u64; block.rows()];
            for expr in items {
                let term = eval_block(expr, left_ty, block, ctx)?;
                if let Some((buffer, selection)) = term.buffer() {
                    macro_rules! mark {
                        ($values:expr) => {
                            if let Some(values) = selection.contiguous($values) {
                                mark_intersection(&mut matches, values, mask);
                                continue;
                            }
                        };
                    }
                    match buffer.view().values {
                        ColumnView::UInt8(values) => {
                            mark!(values);
                        }
                        ColumnView::UInt16(values) => {
                            mark!(values);
                        }
                        ColumnView::UInt32(values) => {
                            mark!(values);
                        }
                        ColumnView::UInt64(values) => {
                            mark!(values);
                        }
                        _ => {}
                    }
                }
                for (i, bits) in matches.iter_mut().enumerate() {
                    let value = term.as_u64(i).expect("unsigned array element");
                    if value < 64 {
                        *bits |= (1u64 << value) & mask;
                    }
                }
            }
            for bits in &mut matches {
                *bits = u64::from(bits.count_ones());
            }
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(matches)))))
        }
        _ => Ok(None),
    }
}

/** Each set bit is a distinct reference value present in this row. */
fn mark_intersection<T: Copy + Into<u64>>(matches: &mut [u64], values: &[T], mask: u64) {
    for (bits, &value) in matches.iter_mut().zip(values) {
        let value = value.into();
        if value < 64 {
            *bits |= mask & (1u64 << value);
        }
    }
}

fn pure_numeric_input(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Literal(_) | EvalExpr::Column(_) => true,
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } => {
            matches!(
                op,
                ArithmeticOp::Plus
                    | ArithmeticOp::Minus
                    | ArithmeticOp::Multiply
                    | ArithmeticOp::Divide
            ) && call.result_type() == &DataType::Float64
                && call
                    .arg_types()
                    .iter()
                    .all(|ty| number_kind(ty).is_some() && !ty.holds_null())
                && pure_numeric_input(left)
                && pure_numeric_input(right)
        }
        EvalExpr::Cast { caster, operand } => caster.is_identity() && pure_numeric_input(operand),
        EvalExpr::Func { func, kernel, args } => {
            func.deterministic()
                && matches!(
                    kernel.signature(),
                    Some(("floor" | "round" | "abs", [DataType::Float64], _))
                )
                && args.iter().all(pure_numeric_input)
        }
        _ => false,
    }
}

/** Select the Kth item of a stable ascending sort. Later equal zeros or NaNs
 * never displace earlier ones, preserving the selected value's original bits. */
fn lowest_rank<const K: usize>(columns: &[&[f64]], rows: usize) -> Vec<f64> {
    let precedes = |left: f64, right: f64| left < right || (!left.is_nan() && right.is_nan());
    let insert = |best: &mut [f64; K], mut i: usize, value: f64| {
        while i > 0 && precedes(value, best[i - 1]) {
            best[i] = best[i - 1];
            i -= 1;
        }
        best[i] = value;
    };
    let mut output = Vec::with_capacity(rows);
    for row in 0..rows {
        let mut best = [0.0; K];
        for (i, column) in columns[..K].iter().enumerate() {
            insert(&mut best, i, column[row]);
        }
        for column in &columns[K..] {
            let value = column[row];
            if precedes(value, best[K - 1]) {
                insert(&mut best, K - 1, value);
            }
        }
        output.push(best[K - 1]);
    }
    output
}

fn floats<'a>(items: &[EvalExpr], block: &'a Block) -> Option<Vec<&'a [f64]>> {
    items
        .iter()
        .map(|item| {
            let EvalExpr::Column(r) = item else {
                return None;
            };
            let column = block.column(*r).ok()?;
            (column.data_type() == &DataType::Float64)
                .then(|| dense_f64(column))
                .flatten()
        })
        .collect()
}

fn constants<T>(expr: &EvalExpr, read: impl Fn(&Value) -> Option<T>) -> Option<Vec<T>> {
    match expr {
        EvalExpr::Literal(Value::Array(items)) => items.iter().map(read).collect(),
        EvalExpr::Array(items) => items
            .iter()
            .map(|e| match e {
                EvalExpr::Literal(value) => read(value),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

/** Evaluate arithmetic lambdas on fixed arrays of source columns. Each array position
is a column, so a reduction needs one running result per input row. */
pub(super) fn fixed_array_reduction(
    expr: &EvalExpr,
    count: bool,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let EvalExpr::HigherOrderFunc {
        kernel,
        args,
        lambdas,
        ..
    } = expr
    else {
        return Ok(None);
    };
    let [lambda] = lambdas.as_slice() else {
        return Ok(None);
    };
    let Some((name, _, _)) = kernel.signature() else {
        return Ok(None);
    };
    // A first-match search may skip later elements. Only evaluate all positions
    // together when the comparison has no conversion or execution errors.
    let first_index = count
        && name.eq_ignore_ascii_case("array_first_index")
        && matches!(&lambda.body, EvalExpr::Compare { call, .. }
            if call.arg_types().iter().all(|ty| number_kind(ty).is_some()));
    if !(first_index || name.eq_ignore_ascii_case(if count { "array_count" } else { "array_map" }))
    {
        return Ok(None);
    }
    let simple_argument =
        |expr: &EvalExpr| matches!(expr, EvalExpr::Literal(_) | EvalExpr::Column(_));
    let simple_body = match &lambda.body {
        EvalExpr::Arith {
            op: ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply,
            left,
            right,
            ..
        }
        | EvalExpr::Compare { left, right, .. } => simple_argument(left) && simple_argument(right),
        _ => false,
    };
    if !lambda.deterministic
        || !simple_body
        || (count
            && (*ty != DataType::UInt32
                || !matches!(lambda.return_type, DataType::UInt8 | DataType::Bool)))
        || (!count && (*ty != DataType::Float64 || lambda.return_type != DataType::Float64))
    {
        return Ok(None);
    }
    let Some(arrays) = args
        .iter()
        .map(|arg| match arg {
            EvalExpr::Array(items)
                if items
                    .iter()
                    .all(|v| matches!(v, EvalExpr::Column(_) | EvalExpr::Literal(_))) =>
            {
                Some(items)
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(first) = arrays.first() else {
        return Ok(None);
    };
    if arrays.len() != lambda.parameters || arrays.iter().any(|items| items.len() != first.len()) {
        return Ok(None);
    }
    let mut sums = if count {
        Vec::new()
    } else {
        vec![0.0; block.rows()]
    };
    let mut counts = if count {
        vec![0u64; block.rows()]
    } else {
        Vec::new()
    };
    for i in 0..first.len() {
        let mut body = lambda.body.clone();
        crate::replace_columns(&mut body, &mut |r| {
            r.checked_sub(lambda.parameter_base)
                .and_then(|p| arrays.get(p))
                .map(|items| items[i].clone())
        });
        let term = eval_block(&body, &lambda.return_type, block, ctx)?;
        if count {
            if let Some((values, selection)) = term.buffer()
                && let ColumnView::UInt8(mask) = values.view().values
                && let Some(mask) = match selection {
                    RowSelection::All => Some(mask),
                    RowSelection::Range { start, end } => {
                        Some(&mask[*start as usize..*end as usize])
                    }
                    _ => None,
                }
            {
                if first_index {
                    for (n, &byte) in counts.iter_mut().zip(mask) {
                        if *n == 0 && byte != 0 {
                            *n = i as u64 + 1;
                        }
                    }
                } else {
                    for (n, &byte) in counts.iter_mut().zip(mask) {
                        *n += u64::from(byte != 0);
                    }
                }
            } else {
                for (r, n) in counts.iter_mut().enumerate() {
                    if term.as_u64(r).unwrap_or(0) != 0 {
                        if !first_index {
                            *n += 1;
                        } else if *n == 0 {
                            *n = i as u64 + 1;
                        }
                    }
                }
            }
        } else if let Some(values) = dense_f64(&term) {
            for (sum, &value) in sums.iter_mut().zip(values) {
                *sum += value;
            }
        } else {
            for (r, sum) in sums.iter_mut().enumerate() {
                *sum += term.as_f64(r).expect("Float64 lambda result");
            }
        }
    }
    let output = if count {
        ColumnBuffer::from_unsigned(ty, counts)?
    } else {
        ColumnBuffer::from_f64(sums)
    };
    Ok(Some(Column::new(Arc::new(output))))
}
