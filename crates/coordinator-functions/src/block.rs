use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer};
use coordinator_expr::FnContext;
use coordinator_types::time::{SECONDS_PER_DAY, days_from_civil, iso_weekday};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use crate::builtin::Call;
use crate::datetime::{civil, integer, optional_zone, parts_number, zone_of};

/** Evaluate a contiguous logarithm with the system vector math library. */
#[cfg(target_os = "macos")]
fn log2_slice(values: &[f64]) -> Vec<f64> {
    #[link(name = "Accelerate", kind = "framework")]
    unsafe extern "C" {
        fn vvlog2(output: *mut f64, input: *const f64, count: *const i32);
    }
    let mut output = Vec::<f64>::with_capacity(values.len());
    for chunk in values.chunks(i32::MAX as usize) {
        let count = chunk.len() as i32;
        // SAFETY: the input and output do not overlap, and the reservation has
        // space for all count doubles written by vvlog2 before its return.
        unsafe {
            vvlog2(
                output.spare_capacity_mut().as_mut_ptr().cast(),
                chunk.as_ptr(),
                &count,
            );
            output.set_len(output.len() + chunk.len());
        }
    }
    output
}

/** Evaluate a hot built-in directly over columns, or return `None` for its row body. */
pub(crate) fn call(
    call: &Call,
    types: &[DataType],
    args: &[Column],
    result: &DataType,
    _ctx: &mut dyn FnContext,
) -> Result<Option<Column>> {
    let rows = args.first().map_or(0, Column::len);
    let name = call.name.as_ref();
    if matches!(
        (name, result),
        ("sha256", DataType::FixedString(32)) | ("hex_encode", DataType::String)
    ) && matches!(types, [DataType::String | DataType::FixedString(_)])
    {
        use sha2::{Digest, Sha256};
        let read = args[0].string_reader();
        let output = if name == "sha256" {
            ColumnBuffer::from_fixed_strings::<32>(
                (0..rows)
                    .map(|row| Sha256::digest(read(row).expect("binary digest argument")).into()),
            )
        } else {
            ColumnBuffer::from_string_rows(rows, |row, out| {
                crate::scalar::misc::push_hex(out, read(row).expect("binary hex argument"));
            })
        };
        return Ok(Some(Column::new(Arc::new(output))));
    }
    if name == "base64_encode"
        && matches!(types, [DataType::String | DataType::FixedString(_)])
        && *result == DataType::String
    {
        let read = args[0].string_reader();
        let output = ColumnBuffer::from_string_rows(rows, |row, out| {
            crate::scalar::string::push_base64(out, read(row).expect("binary base64 argument"));
        });
        return Ok(Some(Column::new(Arc::new(output))));
    }
    if matches!(
        name,
        "add_days" | "subtract_days" | "add_weeks" | "subtract_weeks"
    ) && matches!(types, [DataType::Date | DataType::Date32, second] if second.is_integer())
        && result == &types[0]
        && let Some(raw_delta) = args[1].constant_value().and_then(|value| match value {
            Value::Int64(delta) => Some(*delta),
            Value::UInt64(delta) => i64::try_from(*delta).ok(),
            _ => None,
        })
    {
        let mut delta = raw_delta;
        if matches!(name, "subtract_days" | "subtract_weeks") {
            delta = delta.wrapping_neg();
        }
        if matches!(name, "add_weeks" | "subtract_weeks") {
            delta = delta.wrapping_mul(7);
        }
        if *result == DataType::Date
            && let Some((buffer, selection)) = args[0].buffer()
            && let coordinator_columns::ColumnView::UInt16(values) = buffer.view().values
        {
            let shift = delta as u16;
            let moved = if let Some(dense) = selection.contiguous(values) {
                dense.iter().map(|&day| day.wrapping_add(shift)).collect()
            } else {
                (0..rows)
                    .map(|row| values[selection.source_row(row)].wrapping_add(shift))
                    .collect()
            };
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_dates(moved)))));
        }
        if *result == DataType::Date32
            && let Some((buffer, selection)) = args[0].buffer()
            && let coordinator_columns::ColumnView::Int32(values) = buffer.view().values
        {
            let shift = delta as i32;
            let moved = if let Some(dense) = selection.contiguous(values) {
                dense.iter().map(|&day| day.wrapping_add(shift)).collect()
            } else {
                (0..rows)
                    .map(|row| values[selection.source_row(row)].wrapping_add(shift))
                    .collect()
            };
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_date32(
                moved,
            )))));
        }
    }
    if name == "reverse" && types == [DataType::String] && *result == DataType::String {
        let read = args[0].string_reader();
        let output = ColumnBuffer::from_string_rows(rows, |row, bytes| {
            let start = bytes.len();
            bytes.extend_from_slice(read(row).expect("String argument"));
            bytes[start..].reverse();
        });
        return Ok(Some(Column::new(Arc::new(output))));
    }
    if matches!(name, "array_sort" | "array_sort_descending")
        && matches!(types, [DataType::Array(element)] if **element == DataType::UInt8)
        && result == &types[0]
        && let Some((buffer, selection)) = args[0].buffer()
        && let coordinator_columns::ColumnView::Values(values) = buffer.view().values
    {
        // Read the boxed input in place and sort bytes in a reused buffer before
        // constructing the single array owned by each output row.
        let mut output = ColumnBuffer::new(result);
        output.reserve(rows);
        let mut bytes = Vec::new();
        for row in 0..rows {
            let Value::Array(items) = &values[selection.source_row(row)] else {
                return Ok(None);
            };
            bytes.clear();
            bytes.extend(
                items
                    .iter()
                    .map(|v| v.as_u64().expect("UInt8 element") as u8),
            );
            bytes.sort_unstable();
            if name == "array_sort_descending" {
                bytes.reverse();
            }
            output.push(Value::Array(
                bytes.iter().map(|&v| Value::UInt64(u64::from(v))).collect(),
            ))?;
        }
        return Ok(Some(Column::new(Arc::new(output))));
    }
    if name == "to_int64"
        && matches!(types, [DataType::UInt32 | DataType::UInt64])
        && *result == DataType::Int64
        && let Some((buffer, selection)) = args[0].buffer()
    {
        macro_rules! convert {
            ($values:expr) => {{
                match selection.contiguous($values) {
                    Some(dense) => dense.iter().map(|&n| n as i64).collect(),
                    None => (0..rows)
                        .map(|i| $values[selection.source_row(i)] as i64)
                        .collect(),
                }
            }};
        }
        let values = match buffer.view().values {
            coordinator_columns::ColumnView::UInt32(values) => convert!(values),
            coordinator_columns::ColumnView::UInt64(values) => convert!(values),
            _ => return Ok(None),
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(values)))));
    }
    if name == "abs"
        && types == [DataType::Int64]
        && *result == DataType::UInt64
        && let Some((buffer, selection)) = args[0].buffer()
        && let coordinator_columns::ColumnView::Int64(values) = buffer.view().values
    {
        let result = match selection.contiguous(values) {
            Some(dense) => dense.iter().map(|n| n.unsigned_abs()).collect(),
            None => (0..rows)
                .map(|r| values[selection.source_row(r)].unsigned_abs())
                .collect(),
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(result)))));
    }

    if name == "to_uuid" && types == [DataType::String] && *result == DataType::Uuid {
        let read = args[0].string_reader();
        let values =
            (0..rows).map(|row| coordinator_types::read_uuid(read(row).expect("string input")));
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_uuids(
            values,
        )?))));
    }
    if name == "to_float32"
        && types == [DataType::Float64]
        && *result == DataType::Float32
        && let Some((buffer, selection)) = args[0].buffer()
        && let coordinator_columns::ColumnView::Float64(values) = buffer.view().values
    {
        let rounded = match selection.contiguous(values) {
            Some(dense) => dense.iter().map(|&value| value as f32).collect(),
            None => (0..rows)
                .map(|row| values[selection.source_row(row)] as f32)
                .collect(),
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f32(rounded)))));
    }
    if types == [DataType::Float64]
        && *result == DataType::Float64
        && let Some((buffer, selection)) = args[0].buffer()
        && let coordinator_columns::ColumnView::Float64(values) = buffer.view().values
    {
        macro_rules! unary_float {
            ($method:ident) => {{
                let output = match selection.contiguous(values) {
                    Some(slice) => slice.iter().map(|value| value.$method()).collect(),
                    None => (0..rows)
                        .map(|r| values[selection.source_row(r)].$method())
                        .collect(),
                };
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))));
            }};
        }
        match name {
            "abs" => unary_float!(abs),
            "ceil" | "ceiling" => unary_float!(ceil),
            "floor" => unary_float!(floor),
            "trunc" | "truncate" => unary_float!(trunc),
            "round" => unary_float!(round),
            "round_even" | "roundbankers" => unary_float!(round_ties_even),
            "sqrt" => unary_float!(sqrt),
            "cbrt" => unary_float!(cbrt),
            "exp2" => unary_float!(exp2),
            "expm1" => unary_float!(exp_m1),
            "log1p" => unary_float!(ln_1p),
            "log2" => {
                #[cfg(target_os = "macos")]
                if let Some(dense) = selection.contiguous(values).filter(|v| v.len() >= 64) {
                    let output = ColumnBuffer::from_f64(log2_slice(dense));
                    return Ok(Some(Column::new(Arc::new(output))));
                }
                unary_float!(log2)
            }
            _ => {}
        }
    }
    if types == std::slice::from_ref(result)
        && matches!(
            (name, result),
            ("to_uint8", DataType::UInt8)
                | ("to_uint16", DataType::UInt16)
                | ("to_uint32", DataType::UInt32)
                | ("to_uint64", DataType::UInt64)
        )
    {
        return Ok(Some(args[0].clone()));
    }
    if matches!(
        (name, result),
        ("to_uint32", DataType::UInt32)
            | ("to_ipv4", DataType::IPv4)
            | ("to_uint64", DataType::UInt64)
    ) && matches!(
        types,
        [DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64]
    ) {
        if let Some(value) = args[0].constant_value().and_then(Value::as_u64) {
            let value = if *result == DataType::UInt64 {
                value
            } else {
                u64::from(value as u32)
            };
            return Ok(Some(Column::constant(
                result.clone(),
                Value::UInt64(value),
                rows,
            )));
        }
        if let Some((buffer, selection)) = args[0].buffer() {
            fn selected<T: Copy + Into<u64>, O>(
                values: &[T],
                selection: &coordinator_columns::RowSelection,
                cast: impl Fn(u64) -> O,
            ) -> Vec<O> {
                if let Some(dense) = selection.contiguous(values) {
                    dense.iter().map(|&n| cast(n.into())).collect()
                } else {
                    (0..selection.len(values.len()))
                        .map(|row| cast(values[selection.source_row(row)].into()))
                        .collect()
                }
            }
            macro_rules! convert {
                ($cast:expr) => {
                    match buffer.view().values {
                        coordinator_columns::ColumnView::UInt8(v) => selected(v, selection, $cast),
                        coordinator_columns::ColumnView::UInt16(v) => selected(v, selection, $cast),
                        coordinator_columns::ColumnView::UInt32(v) => selected(v, selection, $cast),
                        coordinator_columns::ColumnView::UInt64(v) => selected(v, selection, $cast),
                        _ => return Ok(None),
                    }
                };
            }
            let buffer = if *result == DataType::UInt64 {
                ColumnBuffer::from_u64(convert!(|v| v))
            } else {
                ColumnBuffer::from_u32(result, convert!(|v| v as u32))?
            };
            return Ok(Some(Column::new(Arc::new(buffer))));
        }
    }
    if matches!(
        (name, result),
        ("to_uint16", DataType::UInt16)
            | ("to_uint32", DataType::UInt32)
            | ("to_uint64", DataType::UInt64)
    ) && types == [DataType::Float64]
        && let Some((buffer, selection)) = args[0].buffer()
        && let coordinator_columns::ColumnView::Float64(values) = buffer.view().values
    {
        fn convert<T>(
            values: &[f64],
            selection: &coordinator_columns::RowSelection,
            cast: impl Fn(f64) -> T,
        ) -> Option<Vec<T>> {
            if let Some(slice) = selection.contiguous(values) {
                if !slice.iter().all(|v| v.is_finite()) {
                    return None;
                }
                return Some(slice.iter().copied().map(cast).collect());
            }
            (0..selection.len(values.len()))
                .map(|row| {
                    let value = values[selection.source_row(row)];
                    value.is_finite().then(|| cast(value))
                })
                .collect()
        }
        let output = if *result == DataType::UInt16 {
            let Some(output) = convert(values, selection, |v| u64::from(v as i32 as u16)) else {
                return Ok(None);
            };
            ColumnBuffer::from_unsigned(result, output)?
        } else if *result == DataType::UInt32 {
            let Some(output) = convert(values, selection, |v| v as u32) else {
                return Ok(None);
            };
            ColumnBuffer::from_u32(result, output)?
        } else {
            let Some(output) = convert(values, selection, |v| v as u64) else {
                return Ok(None);
            };
            ColumnBuffer::from_u64(output)
        };
        return Ok(Some(Column::new(Arc::new(output))));
    }

    if name == "date_diff"
        && *result == DataType::Int64
        && let [_, start, end] = types
        && start == end
        && zone_of(start).is_utc()
        && matches!(start, DataType::Date | DataType::DateTime(_))
        && let Some(unit) = args[0].constant_value().and_then(Value::as_bytes)
        && let Some(values) = date_difference(start, unit, &args[1], &args[2])
    {
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(values)))));
    }
    if matches!(types, [DataType::DateTime(_)])
        && *result == DataType::UInt8
        && matches!(name, "day_of_week" | "hour" | "minute" | "second")
        && zone_of(&types[0]).is_utc()
    {
        fn extract(args: &[Column], part: impl Fn(u32) -> u8) -> Option<Vec<u8>> {
            let column = &args[0];
            if let Some((buffer, selection)) = column.buffer() {
                let coordinator_columns::ColumnView::UInt32(values) = buffer.view().values else {
                    return None;
                };
                return Some(match selection.contiguous(values) {
                    Some(slice) => slice.iter().copied().map(part).collect(),
                    None => (0..column.len())
                        .map(|r| part(values[selection.source_row(r)]))
                        .collect(),
                });
            }
            Some(vec![
                part(column.constant_value()?.as_u64()? as u32);
                column.len()
            ])
        }
        let output = match name {
            "day_of_week" => extract(args, |s| ((s / 86_400 + 3) % 7 + 1) as u8),
            "hour" => extract(args, |s| (s / 3600 % 24) as u8),
            "minute" => extract(args, |s| (s / 60 % 60) as u8),
            _ => extract(args, |s| (s % 60) as u8),
        };
        let Some(output) = output else {
            return Ok(None);
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            result, output,
        )?))));
    }
    if name.eq_ignore_ascii_case("json_extract_int") {
        return crate::json::extract_int_block(args, types, result);
    }
    if name == "json_has_path" {
        return crate::json::has_block(args, types, result);
    }
    if name == "json_length" && types == [DataType::String] && *result == DataType::UInt64 {
        let lengths = crate::json::root_lengths(&args[0])?;
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(lengths)))));
    }
    if name.eq_ignore_ascii_case("to_decimal64")
        && let DataType::Decimal {
            precision: 18,
            scale,
        } = result
        && let Some(max) = match types.first() {
            Some(DataType::UInt8) => Some(u8::MAX as u64),
            Some(DataType::UInt16) => Some(u16::MAX as u64),
            Some(DataType::UInt32) => Some(u32::MAX as u64),
            _ => None,
        }
        && let Some(factor) = 10u64.checked_pow(u32::from(*scale))
        && max
            .checked_mul(factor)
            .is_some_and(|v| v <= i64::MAX as u64)
    {
        let Some((buffer, selection)) = args[0].buffer() else {
            return Ok(None);
        };
        fn scale_values<T: Copy + Into<u64>>(
            values: &[T],
            selection: &coordinator_columns::RowSelection,
            factor: u64,
        ) -> Vec<i64> {
            let convert = |v: T| (v.into() * factor) as i64;
            match selection.contiguous(values) {
                Some(slice) => slice.iter().copied().map(convert).collect(),
                None => (0..selection.len(values.len()))
                    .map(|r| convert(values[selection.source_row(r)]))
                    .collect(),
            }
        }
        use coordinator_columns::ColumnView;
        let values = match buffer.view().values {
            ColumnView::UInt8(v) => scale_values(v, selection, factor),
            ColumnView::UInt16(v) => scale_values(v, selection, factor),
            ColumnView::UInt32(v) => scale_values(v, selection, factor),
            _ => return Ok(None),
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_decimal64(
            result, values,
        )?))));
    }
    if matches!(name, "to_uint64_or_null" | "to_uint64_or_zero")
        && types == [DataType::String]
        && result.remove_nullable() == &DataType::UInt64
        && result.is_nullable() == (name == "to_uint64_or_null")
    {
        let nullable = name == "to_uint64_or_null";
        let mut values = Vec::with_capacity(rows);
        let mut nulls = Vec::with_capacity(if nullable { rows } else { 0 });
        let read = args[0].string_reader();
        for row in 0..rows {
            let parsed = read(row).and_then(coordinator_types::checked_unsigned);
            values.push(parsed.unwrap_or_default());
            if nullable {
                nulls.push(u8::from(parsed.is_none()));
            }
        }
        let values = ColumnBuffer::from_u64(values);
        let output = if nullable {
            values.with_numeric_nulls(nulls)?
        } else {
            values
        };
        return Ok(Some(Column::new(Arc::new(output))));
    }
    if name.eq_ignore_ascii_case("to_uint64")
        && types == [DataType::String]
        && *result == DataType::UInt64
    {
        let mut output = Vec::with_capacity(rows);
        for r in 0..rows {
            let input = args[0].as_bytes(r).expect("string integer input");
            let Some(value) = coordinator_types::short_unsigned(input) else {
                return Ok(None);
            };
            output.push(value);
        }
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
    }
    if name.eq_ignore_ascii_case("regex_matches") {
        return crate::scalar::string::match_block(call, types, args, result);
    }
    if name == "regex_extract" {
        return crate::scalar::string::extract_block(call, types, args, result);
    }
    if name.eq_ignore_ascii_case("bit_and")
        && types.len() == 2
        && types.iter().all(|ty| {
            matches!(
                ty,
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            )
        })
        && let Some(mask) = args[1].constant_value().and_then(Value::as_u64)
    {
        let values = (0..rows)
            .map(|r| args[0].as_u64(r).expect("unsigned bit operand") & mask)
            .collect();
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_unsigned(
            result, values,
        )?))));
    }
    if name.eq_ignore_ascii_case("substring") {
        return crate::scalar::string::substring_block(call, types, args, result);
    }
    if name == "right"
        && *result == DataType::String
        && matches!(types[0], DataType::String | DataType::FixedString(_))
        && let Some(width) = args[1].constant_value().and_then(|value| match value {
            Value::Int64(n) => Some(*n),
            Value::UInt64(n) => Some(*n as i64),
            _ => None,
        })
    {
        let read = args[0].string_reader();
        let output = ColumnBuffer::from_string_rows(rows, |row, bytes| {
            bytes.extend_from_slice(crate::scalar::string::right_bytes(
                read(row).expect("string input"),
                width,
            ));
        });
        return Ok(Some(Column::new(Arc::new(output))));
    }
    if name == "ends_with"
        && matches!(
            types,
            [
                DataType::String | DataType::FixedString(_),
                DataType::String | DataType::FixedString(_)
            ]
        )
        && *result == DataType::UInt8
    {
        let read = args[0].string_reader();
        let flags = if let Some(suffix) = args[1].constant_value().and_then(Value::as_bytes) {
            match args[0].map_string_cycles(|_, s| Ok(u8::from(s.ends_with(suffix))))? {
                Some(flags) => flags,
                None => (0..rows)
                    .map(|i| u8::from(read(i).expect("string input").ends_with(suffix)))
                    .collect(),
            }
        } else {
            let suffix = args[1].string_reader();
            (0..rows)
                .map(|row| {
                    u8::from(
                        read(row)
                            .expect("string input")
                            .ends_with(suffix(row).expect("string suffix")),
                    )
                })
                .collect()
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            result, flags,
        )?))));
    }
    if matches!(name, "position" | "position_case_insensitive")
        && matches!(
            types,
            [
                DataType::String | DataType::FixedString(_),
                DataType::String
            ]
        )
        && *result == DataType::UInt64
        && let Some(needle) = args[1].constant_value().and_then(Value::as_bytes)
    {
        let fold = name == "position_case_insensitive";
        let finder = memchr::memmem::Finder::new(needle);
        let position = |bytes: &[u8]| {
            let index = if fold {
                crate::scalar::string::find(bytes, needle, true)
            } else {
                finder.find(bytes)
            };
            index.map_or(0, |i| i as u64 + 1)
        };
        if let Some(values) = args[0].map_string_cycles(|_, s| Ok(position(s)))? {
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(values)))));
        }
        if fold || needle.len() != 1 {
            let read = args[0].string_reader();
            let values = (0..rows)
                .map(|i| position(read(i).expect("string input")))
                .collect();
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(values)))));
        }
    }
    if name.eq_ignore_ascii_case("position") {
        return crate::scalar::string::position_block(call, types, args, result);
    }
    if name.eq_ignore_ascii_case("start_of_interval") {
        return crate::datetime::start_interval_block(call, types, args, result);
    }
    match call.name.as_ref() {
        "greatest" | "least"
            if types.len() >= 2
                && types.iter().all(|ty| *ty == DataType::Float64)
                && *result == DataType::Float64 =>
        {
            fn dense(column: &Column) -> Option<&[f64]> {
                let (buffer, selection) = column.buffer()?;
                let coordinator_columns::ColumnView::Float64(values) = buffer.view().values else {
                    return None;
                };
                selection.contiguous(values)
            }
            if args.len() > 2 {
                // Variadic extrema keep the first equal value, including signed zero.
                // Any ordered value outranks NaN. Two NaNs keep the first payload.
                let greatest = name == "greatest";
                let mut best = if let Some(values) = dense(&args[0]) {
                    values.to_vec()
                } else if let Some(value) = args[0].constant_value().and_then(Value::as_f64) {
                    vec![value; rows]
                } else {
                    return Ok(None);
                };
                let update = |a: &mut f64, b: f64| {
                    if (a.is_nan() && !b.is_nan()) || (greatest && b > *a) || (!greatest && b < *a)
                    {
                        *a = b;
                    }
                };
                for arg in &args[1..] {
                    if let Some(values) = dense(arg) {
                        best.iter_mut().zip(values).for_each(|(a, &b)| update(a, b));
                    } else if let Some(b) = arg.constant_value().and_then(Value::as_f64) {
                        best.iter_mut().for_each(|a| update(a, b));
                    } else {
                        return Ok(None);
                    }
                }
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(best)))));
            }
            // Preserve the right operand on ties and unordered comparisons.
            let greatest = name == "greatest";
            let pick = |x, y| {
                if (greatest && x > y) || (!greatest && x < y) {
                    x
                } else {
                    y
                }
            };
            let values = match (dense(&args[0]), dense(&args[1])) {
                (Some(a), Some(b)) if greatest => a
                    .iter()
                    .zip(b)
                    .map(|(&x, &y)| if x > y { x } else { y })
                    .collect(),
                (Some(a), Some(b)) => a
                    .iter()
                    .zip(b)
                    .map(|(&x, &y)| if x < y { x } else { y })
                    .collect(),
                (Some(a), None)
                    if let Some(y) = args[1].constant_value().and_then(Value::as_f64) =>
                {
                    a.iter().map(|&x| pick(x, y)).collect()
                }
                (None, Some(b))
                    if let Some(x) = args[0].constant_value().and_then(Value::as_f64) =>
                {
                    b.iter().map(|&y| pick(x, y)).collect()
                }
                _ => (0..rows)
                    .map(|row| {
                        pick(
                            args[0].as_f64(row).expect("Float64 argument"),
                            args[1].as_f64(row).expect("Float64 argument"),
                        )
                    })
                    .collect(),
            };
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(values)))))
        }
        "left_pad" | "right_pad"
            if *result == DataType::String
                && types[0].is_string_or_fixed_string()
                && let Some(width) = args[1].constant_value().and_then(|value| match value {
                    Value::UInt64(n) => Some(*n),
                    Value::Int64(n) => Some((*n).max(0) as u64),
                    _ => None,
                })
                && let Some(&byte) = match args.get(2) {
                    None => Some(&b' '),
                    Some(pad) => {
                        pad.constant_value()
                            .and_then(Value::as_bytes)
                            .and_then(|p| match p {
                                [] => Some(&b' '),
                                [byte] => Some(byte),
                                _ => None,
                            })
                    }
                } =>
        {
            if rows > 0 && width > crate::scalar::string::MAX_PAD_LEN as u64 {
                return Err(Error::new(
                    ErrorCode::TooLargeStringSize,
                    "Too large string size",
                ));
            }
            let width = width as usize;
            let left = name == "left_pad";
            let read = args[0].string_reader();
            let padded = ColumnBuffer::from_string_rows(rows, |row, out| {
                let text = read(row).expect("pad input");
                let used = width.min(text.len());
                let padding = width - used;
                if left {
                    out.resize(out.len() + padding, byte);
                }
                out.extend_from_slice(&text[..used]);
                if !left {
                    out.resize(out.len() + padding, byte);
                }
            });
            Ok(Some(Column::new(Arc::new(padded))))
        }
        "length_utf8"
            if matches!(types, [DataType::String | DataType::FixedString(_)])
                && *result == DataType::UInt64 =>
        {
            let read = args[0].string_reader();
            let lengths = (0..rows)
                .map(|row| {
                    crate::scalar::string::character_count(read(row).expect("string argument"))
                })
                .collect();
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(lengths)))))
        }
        "to_string"
            if types == [DataType::UInt64]
                && *result == DataType::String
                && let Some((buffer, selection)) = args[0].buffer()
                && let coordinator_columns::ColumnView::UInt64(values) = buffer.view().values =>
        {
            let mut digits = itoa::Buffer::new();
            let strings = ColumnBuffer::from_string_rows(rows, |row, out| {
                out.extend_from_slice(digits.format(values[selection.source_row(row)]).as_bytes());
            });
            Ok(Some(Column::new(Arc::new(strings))))
        }
        "to_string"
            if args.len() == 1
                && matches!(
                    types[0]
                        .remove_low_cardinality_recursive()
                        .remove_nullable(),
                    DataType::Bool
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Float16
                        | DataType::Float32
                        | DataType::Float64
                ) =>
        {
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            let mut number = itoa::Buffer::new();
            let mut float_buf = Vec::new();
            let storage = types[0].remove_low_cardinality_recursive();
            let kind = storage.remove_nullable();
            let nullable = types[0].holds_null();
            for row in 0..rows {
                if nullable && args[0].is_null(row) {
                    output.push_default();
                    continue;
                }
                match kind {
                    DataType::Bool => {
                        let value = args[0].as_u64(row).expect("boolean column");
                        output.push_bytes(if value != 0 { b"true" } else { b"false" })?;
                    }
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                        let value = args[0].as_i64(row).expect("signed integer column");
                        output.push_bytes(number.format(value).as_bytes())?;
                    }
                    DataType::Float16 | DataType::BFloat16 | DataType::Float32 => {
                        let value = args[0].as_f64(row).expect("floating-point column");
                        float_buf.clear();
                        coordinator_types::write_f32_text(value as f32, &mut float_buf);
                        output.push_bytes(&float_buf)?;
                    }
                    DataType::Float64 => {
                        let value = args[0].as_f64(row).expect("floating-point column");
                        float_buf.clear();
                        coordinator_types::write_f64_text(value, &mut float_buf);
                        output.push_bytes(&float_buf)?;
                    }
                    _ => {
                        let value = args[0].as_u64(row).expect("unsigned integer column");
                        output.push_bytes(number.format(value).as_bytes())?;
                    }
                }
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "to_string" if args.len() == 1 && types[0].is_string_or_fixed_string() => {
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                if args[0].is_null(row) {
                    output.push_default();
                } else {
                    output.push_bytes(args[0].as_bytes(row).unwrap_or_default())?;
                }
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "concat" if types.iter().all(DataType::is_string_or_fixed_string) => {
            let readers: Vec<_> = args.iter().map(Column::string_reader).collect();
            if *result == DataType::String {
                let joined = ColumnBuffer::from_string_rows(rows, |i, out| {
                    for read in &readers {
                        out.extend_from_slice(read(i).expect("concat input"));
                    }
                });
                return Ok(Some(Column::new(Arc::new(joined))));
            }
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            let nullable = types.iter().any(DataType::holds_null);
            for row in 0..rows {
                if nullable && args.iter().any(|arg| arg.is_null(row)) {
                    output.push_default();
                    continue;
                }
                output.push_parts(readers.iter().map(|read| read(row).unwrap_or_default()))?;
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "upper" | "lower" if args.len() == 1 => {
            let upper = call.name.as_ref() == "upper";
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                if args[0].is_null(row) {
                    output.push_default();
                    continue;
                }
                let bytes = args[0].as_bytes(row).unwrap_or_default();
                let value = if upper {
                    bytes.to_ascii_uppercase()
                } else {
                    bytes.to_ascii_lowercase()
                };
                output.push_bytes(&value)?;
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "length" if args.len() == 1 && types[0].is_string_or_fixed_string() => {
            if *result == DataType::UInt64
                && let Some((buffer, selection)) = args[0].buffer()
            {
                let view = buffer.view();
                if view.nulls.is_none() {
                    match view.values {
                        coordinator_columns::ColumnView::Strings { ends, .. } => {
                            let lengths = (0..rows)
                                .map(|row| {
                                    let row = selection.source_row(row);
                                    let start = if row == 0 { 0 } else { ends.end(row - 1) };
                                    (ends.end(row) - start) as u64
                                })
                                .collect();
                            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(
                                lengths,
                            )))));
                        }
                        coordinator_columns::ColumnView::Fixed { width, .. } => {
                            return Ok(Some(Column::constant(
                                result.clone(),
                                Value::UInt64(width as u64),
                                rows,
                            )));
                        }
                        _ => {}
                    }
                }
            }
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                if args[0].is_null(row) {
                    output.push_default();
                } else {
                    output.push_u64(args[0].as_bytes(row).unwrap_or_default().len() as u64)?;
                }
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "to_date" | "to_date32"
            if args.len() <= 2
                && matches!(
                    types[0]
                        .remove_low_cardinality_recursive()
                        .remove_nullable(),
                    DataType::DateTime(_)
                )
                && !types[1..]
                    .iter()
                    .any(|ty| ty.holds_null() || matches!(ty, DataType::LowCardinality(_))) =>
        {
            let storage = types[0].remove_low_cardinality_recursive();
            let base = storage.remove_nullable();
            let zone = if args.len() == 2 {
                optional_zone(call, types, 1)?
            } else {
                zone_of(base)
            };
            if *result == DataType::Date
                && zone.is_utc()
                && let Some((buffer, selection)) = args[0].buffer()
                && let view = buffer.view()
                && view.nulls.is_none()
                && let coordinator_columns::ColumnView::UInt32(seconds) = view.values
            {
                // Every UInt32 timestamp falls within the UInt16 day range.
                let day = |seconds: u32| (seconds / SECONDS_PER_DAY as u32) as u16;
                let days = if let Some(slice) = selection.contiguous(seconds) {
                    slice.iter().copied().map(day).collect()
                } else if let coordinator_columns::RowSelection::Indices(indices) = selection
                    && indices.repeated_ranges().is_none()
                {
                    indices
                        .iter()
                        .map(|&row| day(seconds[row as usize]))
                        .collect()
                } else {
                    (0..rows)
                        .map(|row| day(seconds[selection.source_row(row)]))
                        .collect()
                };
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_dates(days)))));
            }
            let date32 = call.name.as_ref() == "to_date32";
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                let Some(value) = temporal_integer(&args[0], row) else {
                    output.push_default();
                    continue;
                };
                let days = parts_number(base, value, &zone)?.days;
                if date32 {
                    output.push_i64(days.clamp(i64::from(i32::MIN), i64::from(i32::MAX)))?;
                } else {
                    output.push_u64(days.clamp(0, i64::from(u16::MAX)) as u64)?;
                }
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "year" | "quarter" | "month" | "day_of_month" | "day_of_week" | "day_of_year" | "hour"
        | "minute" | "second" | "to_yyyymm" | "to_yyyymmdd" | "to_yyyymmdd_hhmmss" => {
            let storage = types[0].remove_low_cardinality_recursive();
            let base = storage.remove_nullable();
            if !base.is_date_or_date_time()
                || types[1..]
                    .iter()
                    .any(|ty| ty.holds_null() || matches!(ty, DataType::LowCardinality(_)))
            {
                return Ok(None);
            }
            let zone_index = if call.name.as_ref() == "day_of_week" {
                2
            } else {
                1
            };
            if call.name.as_ref() == "day_of_week" && args.len() == 3 && call.constant(2).is_none()
            {
                return Ok(None);
            }
            let zone = if args.len() > zone_index {
                optional_zone(call, types, zone_index)?
            } else {
                zone_of(base)
            };
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                let Some(value) = temporal_integer(&args[0], row) else {
                    output.push_default();
                    continue;
                };
                let parts = parts_number(base, value, &zone)?;
                let date = civil(&parts);
                let year = date.year as i64;
                let month = i64::from(date.month);
                let day = i64::from(date.day);
                let value = match call.name.as_ref() {
                    "year" => year as u64,
                    "quarter" => ((month - 1) / 3 + 1) as u64,
                    "month" => month as u64,
                    "day_of_month" => day as u64,
                    "day_of_week" => {
                        let weekday = i64::from(iso_weekday(parts.days));
                        let mode = args
                            .get(1)
                            .and_then(|column| column.as_u64(row))
                            .unwrap_or(0) as u8
                            % 4;
                        match mode {
                            1 => (weekday - 1) as u64,
                            2 => (weekday % 7) as u64,
                            3 => (weekday % 7 + 1) as u64,
                            _ => weekday as u64,
                        }
                    }
                    "day_of_year" => (parts.days - days_from_civil(year, 1, 1) + 1) as u64,
                    "hour" => u64::from(parts.second_of_day / 3600),
                    "minute" => u64::from((parts.second_of_day / 60) % 60),
                    "second" => u64::from(parts.second_of_day % 60),
                    "to_yyyymm" => (year * 100 + month) as u64,
                    "to_yyyymmdd" => (year * 10000 + month * 100 + day) as u64,
                    "to_yyyymmdd_hhmmss" => {
                        (year * 10000000000
                            + month * 100000000
                            + day * 1000000
                            + i64::from(parts.second_of_day / 3600) * 10000
                            + i64::from((parts.second_of_day / 60) % 60) * 100
                            + i64::from(parts.second_of_day % 60)) as u64
                    }
                    _ => unreachable!(),
                };
                output.push_u64(value)?;
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "start_of_day" | "start_of_week" | "start_of_month" | "start_of_quarter"
        | "start_of_year" => {
            let storage = types[0].remove_low_cardinality_recursive();
            let base = storage.remove_nullable();
            if !base.is_date_or_date_time()
                || types[1..]
                    .iter()
                    .any(|ty| ty.holds_null() || matches!(ty, DataType::LowCardinality(_)))
            {
                return Ok(None);
            }
            let zone_index = if call.name.as_ref() == "start_of_week" {
                2
            } else {
                1
            };
            let zone = if args.len() > zone_index {
                optional_zone(call, types, zone_index)?
            } else {
                zone_of(base)
            };
            let week_mode = if call.name.as_ref() == "start_of_week" && args.len() > 1 {
                let Some(value) = call.constant(1) else {
                    return Ok(None);
                };
                integer(value)
            } else {
                0
            };
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                let Some(value) = temporal_integer(&args[0], row) else {
                    output.push_default();
                    continue;
                };
                let parts = parts_number(base, value, &zone)?;
                let date = civil(&parts);
                let days = match call.name.as_ref() {
                    "start_of_day" => parts.days,
                    "start_of_week" => {
                        let weekday = i64::from(iso_weekday(parts.days));
                        parts.days
                            - if week_mode == 1 {
                                weekday - 1
                            } else {
                                weekday % 7
                            }
                    }
                    "start_of_month" => days_from_civil(date.year as i64, i64::from(date.month), 1),
                    "start_of_quarter" => {
                        let month = (i64::from(date.month) - 1) / 3 * 3 + 1;
                        days_from_civil(date.year as i64, month, 1)
                    }
                    "start_of_year" => days_from_civil(date.year as i64, 1, 1),
                    _ => unreachable!(),
                };
                if call.name.as_ref() == "start_of_day" {
                    output.push_u64(
                        zone.local_to_utc(days * SECONDS_PER_DAY)
                            .clamp(0, i64::from(u32::MAX)) as u64,
                    )?;
                } else {
                    output.push_u64(days.clamp(0, i64::from(u16::MAX)) as u64)?;
                }
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        "to_unix_timestamp"
            if args.len() <= 2
                && types[0]
                    .remove_low_cardinality_recursive()
                    .remove_nullable()
                    .is_date_or_date_time()
                && !types[1..]
                    .iter()
                    .any(|ty| ty.holds_null() || matches!(ty, DataType::LowCardinality(_))) =>
        {
            let storage = types[0].remove_low_cardinality_recursive();
            let base = storage.remove_nullable();
            let zone = optional_zone(call, types, 1)?;
            if matches!(types[0], DataType::DateTime(_))
                && result == &DataType::UInt32
                && let Some((buffer, selection)) = args[0].buffer()
                && let coordinator_columns::ColumnView::UInt32(values) = buffer.view().values
            {
                let seconds = match selection.contiguous(values) {
                    Some(dense) => dense.to_vec(),
                    None => (0..rows).map(|i| values[selection.source_row(i)]).collect(),
                };
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u32(
                    result, seconds,
                )?))));
            }
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            for row in 0..rows {
                let Some(value) = temporal_integer(&args[0], row) else {
                    output.push_default();
                    continue;
                };
                let seconds = parts_number(base, value, &zone)?.seconds;
                output.push_u64(seconds.clamp(0, i64::from(u32::MAX)) as u64)?;
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        _ => Ok(None),
    }
}

fn temporal_integer(column: &Column, row: usize) -> Option<i64> {
    if column.is_null(row) {
        None
    } else if let Some(value) = column.as_i64(row) {
        Some(value)
    } else {
        column.as_u64(row).map(|value| value as i64)
    }
}

/** Compute the difference between two UTC day numbers or epoch seconds,
 * including a constant endpoint. A calendar day starts at midnight UTC. */
fn date_difference(ty: &DataType, unit: &[u8], left: &Column, right: &Column) -> Option<Vec<i64>> {
    use coordinator_columns::ColumnView;
    let day = unit.eq_ignore_ascii_case(b"day");
    if !day && !(matches!(ty, DataType::DateTime(_)) && unit.eq_ignore_ascii_case(b"second")) {
        return None;
    }
    let divisor = if day && matches!(ty, DataType::DateTime(_)) {
        86_400
    } else {
        1
    };
    let difference = |a: u32, b: u32| i64::from(b / divisor) - i64::from(a / divisor);
    if let (Some((a, sa)), Some((b, sb))) = (left.buffer(), right.buffer()) {
        match (a.view().values, b.view().values) {
            (ColumnView::UInt16(a), ColumnView::UInt16(b)) => {
                if let (Some(a), Some(b)) = (sa.contiguous(a), sb.contiguous(b)) {
                    return Some(
                        a.iter()
                            .zip(b)
                            .map(|(&x, &y)| i64::from(y) - i64::from(x))
                            .collect(),
                    );
                }
            }
            (ColumnView::UInt32(a), ColumnView::UInt32(b)) => {
                if let (Some(a), Some(b)) = (sa.contiguous(a), sb.contiguous(b)) {
                    return Some(a.iter().zip(b).map(|(&x, &y)| difference(x, y)).collect());
                }
            }
            _ => {}
        }
    }
    (0..left.len())
        .map(|row| {
            Some(difference(
                left.as_u64(row)? as u32,
                right.as_u64(row)? as u32,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_columns::{Column, ColumnBuffer};
    use coordinator_expr::FnContext;
    use coordinator_types::{ArgType, Collation, DataType, Value};

    use crate::FunctionRegistry;

    struct Ctx;
    impl FnContext for Ctx {
        fn now_unix_millis(&self) -> i64 {
            0
        }
        fn random_i64(&mut self) -> i64 {
            0
        }
        fn fill_random(&mut self, buf: &mut [u8]) {
            buf.fill(0);
        }
    }

    fn eval_block(name: &str, arg_types: &[ArgType<'_>], cols: &[Column]) -> Vec<Value> {
        let reg = FunctionRegistry::builtins();
        let func = reg.resolve_scalar(name, arg_types.len()).unwrap();
        let bound = func.bind(name, arg_types, Collation::Binary).unwrap();
        let rows = cols.first().map_or(0, Column::len);
        let out = bound
            .kernel
            .call_block(cols, rows, &bound.return_type, &mut Ctx)
            .unwrap();
        (0..out.len()).map(|row| out.value(row).unwrap()).collect()
    }

    fn col(ty: &DataType, values: &[Value]) -> Column {
        let mut buf = ColumnBuffer::new(ty);
        for v in values {
            buf.push(v.clone()).unwrap();
        }
        Column::new(Arc::new(buf))
    }

    #[test]
    fn to_string_block_formats_bool_as_true_and_false() {
        let bool_ty = DataType::Bool;
        let nullable_ty = DataType::Bool.make_nullable();
        assert_eq!(
            eval_block(
                "to_string",
                &[ArgType::column(&bool_ty)],
                &[col(&bool_ty, &[Value::UInt64(0), Value::UInt64(1)])],
            ),
            vec![Value::string("false"), Value::string("true")]
        );
        assert_eq!(
            eval_block(
                "to_string",
                &[ArgType::column(&nullable_ty)],
                &[col(
                    &nullable_ty,
                    &[Value::Null, Value::UInt64(1), Value::UInt64(0)]
                )],
            ),
            vec![Value::Null, Value::string("true"), Value::string("false")]
        );
    }

    #[test]
    fn temporal_blocks_handle_nullable_inputs_unsigned_week_mode_and_dynamic_zones() {
        // 2024-01-03 20:00:00 UTC is Wednesday (day 19725). In Asia/Tokyo (+9h) it is
        // 2024-01-04 05:00:00 (Thursday, day 19726).
        let ts = 1_704_312_000u64;
        let dt_tokyo = DataType::from_name("Nullable(DateTime('Asia/Tokyo'))").unwrap();
        let dt_col = col(&dt_tokyo, &[Value::UInt64(ts), Value::Null]);

        // to_date and year on Nullable(DateTime('Asia/Tokyo')) preserve timezone and NULL.
        assert_eq!(
            eval_block(
                "to_date",
                &[ArgType::column(&dt_tokyo)],
                std::slice::from_ref(&dt_col)
            ),
            vec![Value::UInt64(19_726), Value::Null]
        );
        assert_eq!(
            eval_block(
                "year",
                &[ArgType::column(&dt_tokyo)],
                std::slice::from_ref(&dt_col)
            ),
            vec![Value::UInt64(2024), Value::Null]
        );
        assert_eq!(
            eval_block(
                "day_of_month",
                &[ArgType::column(&dt_tokyo)],
                std::slice::from_ref(&dt_col)
            ),
            vec![Value::UInt64(4), Value::Null]
        );

        // start_of_week with unsigned constant mode 1 starts on Monday (2024-01-01 = 19723),
        // not Sunday (2023-12-31 = 19722).
        let date_ty = DataType::Date;
        let date_col = col(&date_ty, &[Value::UInt64(19_725)]);
        let mode_val = Value::UInt64(1);
        let mode_col = Column::constant(DataType::UInt8, mode_val.clone(), 1);
        assert_eq!(
            eval_block(
                "start_of_week",
                &[
                    ArgType::column(&date_ty),
                    ArgType::known(&DataType::UInt8, &mode_val),
                ],
                &[date_col, mode_col],
            ),
            vec![Value::UInt64(19_723)]
        );

        // day_of_week with a non-constant timezone column falls back cleanly instead of erroring.
        let dt_utc = DataType::from_name("DateTime('UTC')").unwrap();
        let dt_vals = col(&dt_utc, &[Value::UInt64(ts), Value::UInt64(ts)]);
        let mode_zero = Column::constant(DataType::UInt8, Value::UInt64(0), 2);
        let tz_col = col(
            &DataType::String,
            &[Value::string("UTC"), Value::string("Asia/Tokyo")],
        );
        assert_eq!(
            eval_block(
                "day_of_week",
                &[
                    ArgType::column(&dt_utc),
                    ArgType::column(&DataType::UInt8),
                    ArgType::column(&DataType::String),
                ],
                &[dt_vals, mode_zero, tz_col],
            ),
            vec![Value::UInt64(3), Value::UInt64(4)]
        );

        // to_unix_timestamp on Nullable(String) parses text rather than failing temporal decode.
        let nullable_str = DataType::String.make_nullable();
        let str_col = col(
            &nullable_str,
            &[Value::string("2024-01-03 20:00:00"), Value::Null],
        );
        assert_eq!(
            eval_block(
                "to_unix_timestamp",
                &[ArgType::column(&nullable_str)],
                &[str_col]
            ),
            vec![Value::UInt64(ts), Value::Null]
        );
    }
}
