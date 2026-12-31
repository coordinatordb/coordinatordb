/*!
 * Shared numeric column views, typed scalar inputs, and remainder helpers for block evaluation.
 */

use super::*;

/** Borrow the contiguous values of a plain non-null Float64 column. */
pub(super) fn dense_f64(column: &Column) -> Option<&[f64]> {
    let (buffer, selection) = column.buffer()?;
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    let ColumnView::Float64(values) = view.values else {
        return None;
    };
    match selection {
        RowSelection::All => Some(values),
        RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
        _ => None,
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum NumberKind {
    Unsigned,
    Signed,
    Float,
}

pub(super) fn number_kind(ty: &DataType) -> Option<NumberKind> {
    match ty {
        DataType::LowCardinality(inner) | DataType::Nullable(inner) => number_kind(inner),
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(NumberKind::Unsigned),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Some(NumberKind::Signed)
        }
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Some(NumberKind::Float)
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
pub(super) enum Number {
    Unsigned(u64),
    Signed(i64),
    Float(f64),
}

pub(super) fn number(column: &Column, row: usize) -> Option<Number> {
    if column.is_null(row) {
        return None;
    }
    match number_kind(column.data_type())? {
        NumberKind::Unsigned => column.as_u64(row).map(Number::Unsigned),
        NumberKind::Signed => column.as_i64(row).map(Number::Signed),
        NumberKind::Float => column.as_f64(row).map(Number::Float),
    }
}

impl Number {
    pub(super) fn float(self) -> f64 {
        match self {
            Self::Unsigned(value) => value as f64,
            Self::Signed(value) => value as f64,
            Self::Float(value) => value,
        }
    }

    pub(super) fn unsigned(self) -> u64 {
        match self {
            Self::Unsigned(value) => value,
            Self::Signed(value) => value as u64,
            Self::Float(value) => value as u64,
        }
    }
}

#[derive(Clone)]
pub(super) enum FloatInput<'a> {
    Buffer(&'a [f64], &'a RowSelection),
    View(ColumnView<'a>, &'a RowSelection),
    Constant(f64),
}

pub(super) fn float_input(column: &Column) -> Option<FloatInput<'_>> {
    number_kind(column.data_type())?;
    match column {
        Column::Buffer { values, selection } => {
            if column.data_type().holds_null() {
                return None;
            }
            let view = values.view();
            if view.nulls.is_some() {
                return None;
            }
            match view.values {
                ColumnView::Float64(values) => Some(FloatInput::Buffer(values, selection)),
                values => Some(FloatInput::View(values, selection)),
            }
        }
        Column::Constant { value, .. } if !value.is_null() => {
            number(column, 0).map(|value| FloatInput::Constant(value.float()))
        }
        _ => None,
    }
}

fn view_float(values: &ColumnView<'_>, row: usize) -> f64 {
    match values {
        ColumnView::UInt8(values) => values[row] as f64,
        ColumnView::UInt16(values) => values[row] as f64,
        ColumnView::UInt32(values) => values[row] as f64,
        ColumnView::UInt64(values) => values[row] as f64,
        ColumnView::Int8(values) => values[row] as f64,
        ColumnView::Int16(values) => values[row] as f64,
        ColumnView::Int32(values) => values[row] as f64,
        ColumnView::Int64(values) => values[row] as f64,
        ColumnView::UInt128(values) => values[row] as f64,
        ColumnView::Int128(values) => values[row] as f64,
        ColumnView::Float32(values) => values[row] as f64,
        ColumnView::Float64(values) => values[row],
        ColumnView::Dictionary { keys, codes, .. } => view_float(keys, codes.get(row)),
        ColumnView::Fixed { .. } => values.as_f64(row).expect("numeric fixed-width input"),
        _ => unreachable!("numeric input has a numeric view"),
    }
}

fn float_at(input: &FloatInput<'_>, row: usize) -> f64 {
    match input {
        FloatInput::Buffer(values, selection) => values[selection.source_row(row)],
        FloatInput::View(values, selection) => view_float(values, selection.source_row(row)),
        FloatInput::Constant(value) => *value,
    }
}

pub(super) fn map_float<T: Clone>(
    input: FloatInput<'_>,
    rows: usize,
    map: impl Fn(f64) -> T,
) -> Vec<T> {
    match input {
        FloatInput::Buffer(values, RowSelection::All) => values.iter().map(|&v| map(v)).collect(),
        FloatInput::Buffer(values, RowSelection::Range { start, end }) => values
            [*start as usize..*end as usize]
            .iter()
            .map(|&v| map(v))
            .collect(),
        FloatInput::Buffer(values, RowSelection::Indices(indices)) => indices
            .iter()
            .map(|&row| map(values[row as usize]))
            .collect(),
        FloatInput::Constant(value) => std::iter::repeat_n(map(value), rows).collect(),
        input => (0..rows).map(|row| map(float_at(&input, row))).collect(),
    }
}

pub(super) fn binary_float(
    left: FloatInput<'_>,
    right: FloatInput<'_>,
    rows: usize,
    op: impl Fn(f64, f64) -> f64 + Copy,
) -> Vec<f64> {
    match (left, right) {
        (
            FloatInput::Buffer(left, RowSelection::All),
            FloatInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right))
            .collect(),
        (
            FloatInput::Buffer(left, RowSelection::All),
            FloatInput::View(ColumnView::UInt8(right), RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right as f64))
            .collect(),
        (
            FloatInput::Buffer(left, RowSelection::All),
            FloatInput::View(ColumnView::UInt64(right), RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right as f64))
            .collect(),
        (
            FloatInput::View(ColumnView::UInt8(left), RowSelection::All),
            FloatInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left as f64, right))
            .collect(),
        (
            FloatInput::View(ColumnView::UInt64(left), RowSelection::All),
            FloatInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left as f64, right))
            .collect(),
        (FloatInput::Buffer(left, left_selection), FloatInput::Buffer(right, right_selection)) => {
            (0..rows)
                .map(|row| {
                    op(
                        left[left_selection.source_row(row)],
                        right[right_selection.source_row(row)],
                    )
                })
                .collect()
        }
        (
            FloatInput::Buffer(left, left_selection),
            FloatInput::View(ColumnView::UInt8(right), right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)],
                    right[right_selection.source_row(row)] as f64,
                )
            })
            .collect(),
        (
            FloatInput::Buffer(left, left_selection),
            FloatInput::View(ColumnView::UInt64(right), right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)],
                    right[right_selection.source_row(row)] as f64,
                )
            })
            .collect(),
        (
            FloatInput::View(ColumnView::UInt8(left), left_selection),
            FloatInput::Buffer(right, right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)] as f64,
                    right[right_selection.source_row(row)],
                )
            })
            .collect(),
        (
            FloatInput::View(ColumnView::UInt64(left), left_selection),
            FloatInput::Buffer(right, right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)] as f64,
                    right[right_selection.source_row(row)],
                )
            })
            .collect(),
        (FloatInput::Buffer(values, selection), FloatInput::Constant(right)) => {
            map_float(FloatInput::Buffer(values, selection), rows, |left| {
                op(left, right)
            })
        }
        (FloatInput::Constant(left), FloatInput::Buffer(values, selection)) => {
            map_float(FloatInput::Buffer(values, selection), rows, |right| {
                op(left, right)
            })
        }
        (FloatInput::Constant(left), FloatInput::Constant(right)) => {
            vec![op(left, right); rows]
        }
        (left, right) => (0..rows)
            .map(|row| op(float_at(&left, row), float_at(&right, row)))
            .collect(),
    }
}

#[derive(Clone)]
pub(super) enum UIntInput<'a> {
    Buffer(&'a [u64], &'a RowSelection),
    View(ColumnView<'a>, &'a RowSelection),
    Constant(u64),
}

pub(super) fn uint_input(column: &Column) -> Option<UIntInput<'_>> {
    if number_kind(column.data_type()) != Some(NumberKind::Unsigned) {
        return None;
    }
    match column {
        Column::Buffer { values, selection } => {
            if column.data_type().holds_null() {
                return None;
            }
            let view = values.view();
            if view.nulls.is_some() {
                return None;
            }
            match view.values {
                ColumnView::UInt64(values) => Some(UIntInput::Buffer(values, selection)),
                values => Some(UIntInput::View(values, selection)),
            }
        }
        Column::Constant { value, .. } if !value.is_null() => {
            value.as_u64().map(UIntInput::Constant)
        }
        _ => None,
    }
}

pub(super) fn uint_at(input: &UIntInput<'_>, row: usize) -> u64 {
    match input {
        UIntInput::Buffer(values, selection) => values[selection.source_row(row)],
        UIntInput::View(values, selection) => values
            .as_u64(selection.source_row(row))
            .expect("unsigned input has an unsigned view"),
        UIntInput::Constant(value) => *value,
    }
}

pub(super) fn map_uint<T: Clone>(
    input: UIntInput<'_>,
    rows: usize,
    map: impl Fn(u64) -> T,
) -> Vec<T> {
    fn selected<I: Copy + Into<u64>, O>(
        values: &[I],
        selection: &RowSelection,
        map: impl Fn(u64) -> O,
    ) -> Vec<O> {
        match selection {
            RowSelection::Indices(indices) => indices
                .iter()
                .map(move |&row| map(values[row as usize].into()))
                .collect(),
            _ => selection
                .contiguous(values)
                .expect("contiguous selection")
                .iter()
                .map(move |&v| map(v.into()))
                .collect(),
        }
    }
    match input {
        UIntInput::Buffer(values, selection) => selected(values, selection, map),
        UIntInput::View(ColumnView::UInt8(values), selection) => selected(values, selection, map),
        UIntInput::View(ColumnView::UInt16(values), selection) => selected(values, selection, map),
        UIntInput::View(ColumnView::UInt32(values), selection) => selected(values, selection, map),
        UIntInput::Constant(value) => std::iter::repeat_n(map(value), rows).collect(),
        input => (0..rows).map(|row| map(uint_at(&input, row))).collect(),
    }
}

pub(super) fn binary_uint(
    left: UIntInput<'_>,
    right: UIntInput<'_>,
    rows: usize,
    op: impl Fn(u64, u64) -> u64 + Copy,
) -> Vec<u64> {
    match (left, right) {
        (
            UIntInput::Buffer(left, RowSelection::All),
            UIntInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right))
            .collect(),
        (left, UIntInput::Constant(right)) => map_uint(left, rows, |value| op(value, right)),
        (UIntInput::Constant(left), right) => map_uint(right, rows, |value| op(left, value)),
        (left, right) => (0..rows)
            .map(|row| op(uint_at(&left, row), uint_at(&right, row)))
            .collect(),
    }
}

/** Test unsigned divisibility without constructing quotients. Multiplication by
 * the modular inverse maps odd multiples to consecutive quotients. Rotating the
 * power-of-two factor out puts any failed low bits above the largest quotient. */
fn divisible_mask(input: UIntInput<'_>, divisor: u64, rows: usize, equals: bool) -> Vec<u8> {
    if divisor.is_power_of_two() {
        return map_uint(input, rows, move |n| {
            u8::from((n & (divisor - 1) == 0) == equals)
        });
    }
    let shift = divisor.trailing_zeros();
    let odd = divisor >> shift;
    let mut inverse = 1u64;
    // The inverse is correct modulo 2 initially; each iteration doubles the bit count.
    for _ in 0..6 {
        inverse = inverse.wrapping_mul(2u64.wrapping_sub(odd.wrapping_mul(inverse)));
    }
    let maximum = u64::MAX / divisor;
    let flag = move |n: u64| {
        let quotient = n.wrapping_mul(inverse).rotate_right(shift);
        u8::from((quotient <= maximum) == equals)
    };
    if let UIntInput::Buffer(values, selection) = &input
        && let Some(values) = selection.contiguous(values)
    {
        // Independent products share the divisor parameters and write eight flags at once.
        let (chunks, tail) = values.as_chunks::<8>();
        let mut mask = Vec::with_capacity(values.len());
        for chunk in chunks {
            mask.extend_from_slice(&chunk.map(flag));
        }
        mask.extend(tail.iter().copied().map(flag));
        return mask;
    }
    map_uint(input, rows, flag)
}

/** Compare unsigned remainders with a constant bound. An ordered comparison
 * needs only the fractional part of a reciprocal product when the numerator fits. */
pub(super) fn remainder_comparison(
    input: UIntInput<'_>,
    divisor: u64,
    op: ComparisonOp,
    bound: u64,
    rows: usize,
) -> Vec<u8> {
    use ComparisonOp::*;
    let (end, invert) = match op {
        Equals | NotEquals => {
            if bound == 0 {
                return divisible_mask(input, divisor, rows, op == Equals);
            }
            return map_remainders(input, divisor, rows, |r| {
                u8::from((r == bound) == (op == Equals))
            });
        }
        Less | GreaterOrEquals => (bound, op == GreaterOrEquals),
        LessOrEquals | Greater => (bound.saturating_add(1), op == Greater),
    };
    if end == 0 || end >= divisor {
        return vec![u8::from((end != 0) != invert); rows];
    }
    if divisor <= u64::from(u32::MAX) && !divisor.is_power_of_two() {
        const SCALE: u64 = 1 << 32;
        let multiplier = SCALE.div_ceil(divisor);
        let error = multiplier * divisor - SCALE;
        let limit = (SCALE - 1) / error;
        let fits = match &input {
            UIntInput::View(ColumnView::UInt8(_), _) => u64::from(u8::MAX) <= limit,
            UIntInput::View(ColumnView::UInt16(_), _) => u64::from(u16::MAX) <= limit,
            UIntInput::View(ColumnView::UInt32(v), s) => s
                .contiguous(v)
                .is_some_and(|v| u64::from(v.iter().fold(0, |bits, &n| bits | n)) <= limit),
            UIntInput::Buffer(v, s) => s
                .contiguous(v)
                .is_some_and(|v| v.iter().fold(0, |bits, &n| bits | n) <= limit),
            UIntInput::Constant(n) => *n <= limit,
            _ => false,
        };
        if fits {
            // For n * error < SCALE, floor(low32(n * multiplier) * divisor / SCALE)
            // is exactly n % divisor. Move the threshold outside the row loop.
            let threshold = (end * SCALE).div_ceil(divisor) as u32;
            return map_uint(input, rows, |n| {
                u8::from(((n as u32).wrapping_mul(multiplier as u32) < threshold) != invert)
            });
        }
    }
    map_remainders(input, divisor, rows, |r| u8::from((r < end) != invert))
}

/** Evaluate a nonzero constant remainder and consume it before writing the output. */
pub(super) fn map_remainders<T: Clone>(
    input: UIntInput<'_>,
    divisor: u64,
    rows: usize,
    map: impl Fn(u64) -> T,
) -> Vec<T> {
    if divisor.is_power_of_two() {
        let mask = divisor - 1;
        return map_uint(input, rows, |value| map(value & mask));
    }
    // Products of two 32-bit words fit a native SIMD widening multiply.
    // floor(2^32 / d) underestimates the quotient by at most one for n < 2^32.
    let narrow = match &input {
        UIntInput::View(
            ColumnView::UInt8(_) | ColumnView::UInt16(_) | ColumnView::UInt32(_),
            _,
        ) => true,
        UIntInput::Buffer(values, selection) => selection
            .contiguous(values)
            .is_some_and(|slice| slice.iter().fold(0, |bits, &n| bits | n) <= u64::from(u32::MAX)),
        UIntInput::Constant(value) => *value <= u64::from(u32::MAX),
        _ => false,
    };
    if narrow {
        let Ok(d) = u32::try_from(divisor) else {
            return map_uint(input, rows, map);
        };
        let reciprocal = (1_u64 << 32) / divisor;
        return map_uint(input, rows, |value| {
            let n = value as u32;
            let q = ((u64::from(n) * reciprocal) >> 32) as u32;
            let r = n - q * d;
            map(u64::from(if r >= d { r - d } else { r }))
        });
    }
    let divider = fastdivide::DividerU64::divide_by(divisor);
    map_uint(input, rows, |value| {
        map(value - divider.divide(value) * divisor)
    })
}

/** Read consecutive Float64 values and their matching validity flags. */
pub(super) fn dense_float_with_nulls(column: &Column) -> Option<(&[f64], Option<&[u8]>)> {
    let (buffer, selection) = column.buffer()?;
    let view = buffer.view();
    let ColumnView::Float64(values) = view.values else {
        return None;
    };
    let flags = match view.nulls {
        Some(flags) => Some(selection.contiguous(flags)?),
        None => None,
    };
    Some((selection.contiguous(values)?, flags))
}
pub(super) fn float_constant(column: &Column) -> Option<f64> {
    let value = column.constant_value()?;
    match value {
        Value::Float64(v) => Some(*v),
        Value::Int64(v) => Some(*v as f64),
        Value::UInt64(v) => Some(*v as f64),
        _ => None,
    }
}
pub(super) fn exact_f64_literal(value: &Value) -> Option<f64> {
    const EXACT: u64 = 1 << 53;
    match value {
        Value::Float64(value) => Some(*value),
        Value::UInt64(value) if *value <= EXACT => Some(*value as f64),
        Value::Int64(value) if value.unsigned_abs() <= EXACT => Some(*value as f64),
        _ => None,
    }
}
