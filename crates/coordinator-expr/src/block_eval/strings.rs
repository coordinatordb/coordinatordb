/*!
 * Block string fast paths: concatenation, length folding, padded integer formatting, hex slices, splits, and affixes.
 */

use super::numeric::{UIntInput, uint_input};
use super::*;

#[inline]
fn decimal_digits_u64(v: u64) -> u64 {
    if v < 10 {
        1
    } else if v < 100 {
        2
    } else if v < 1_000 {
        3
    } else if v < 10_000 {
        4
    } else if v < 100_000 {
        5
    } else if v < 1_000_000 {
        6
    } else if v < 10_000_000 {
        7
    } else if v < 100_000_000 {
        8
    } else if v < 1_000_000_000 {
        9
    } else {
        u64::from(v.ilog10()) + 1
    }
}

fn flatten_concat_parts<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) -> bool {
    match expr {
        EvalExpr::Concat { left, right } => {
            if !flatten_concat_parts(left, out) {
                out.push(left);
            }
            if !flatten_concat_parts(right, out) {
                out.push(right);
            }
            true
        }
        EvalExpr::Func { kernel, args, .. }
            if kernel.signature().is_some_and(|(name, types, _)| {
                name.eq_ignore_ascii_case("concat")
                    && types.iter().all(DataType::is_string_or_fixed_string)
            }) =>
        {
            for arg in args {
                if !flatten_concat_parts(arg, out) {
                    out.push(arg);
                }
            }
            true
        }
        _ => false,
    }
}

/**
 * Count bytes (`utf8 == false`) or UTF-8 characters (`utf8 == true`) across a `concat(...)` or
 * `||` expression without materializing the concatenated string.
 *
 * For `utf8 == true`, every fragment must independently be valid UTF-8 so malformed bytes
 * cannot merge across a boundary into a valid scalar.
 */
pub(super) fn concat_string_lengths(
    expr: &EvalExpr,
    block: &Block,
    utf8: bool,
) -> Result<Option<Column>> {
    let mut parts = Vec::new();
    if !flatten_concat_parts(expr, &mut parts) || parts.is_empty() {
        return Ok(None);
    }
    let rows = block.rows();
    let mut lengths = vec![0u64; rows];
    let mut constant = 0u64;
    for input in parts {
        match input {
            EvalExpr::Literal(value) => {
                let Some(bytes) = value.as_bytes() else {
                    return Ok(None);
                };
                if utf8 {
                    let Ok(text) = std::str::from_utf8(bytes) else {
                        return Ok(None);
                    };
                    constant += text.chars().count() as u64;
                } else {
                    constant += bytes.len() as u64;
                }
            }
            EvalExpr::Column(register) => {
                let column = block.column(*register)?;
                if !utf8 && let DataType::FixedString(width) = column.data_type() {
                    constant += *width as u64;
                    continue;
                }
                if !utf8 {
                    if let Some((buffer, selection)) = column.buffer()
                        && let view = buffer.view()
                        && view.nulls.is_none()
                        && let ColumnView::Strings { ends, .. } = view.values
                    {
                        match (selection, ends) {
                            (RowSelection::All, coordinator_columns::OffsetsView::U32(e)) => {
                                let mut prev = 0u32;
                                for (total, &end) in lengths.iter_mut().zip(e) {
                                    *total += u64::from(end - prev);
                                    prev = end;
                                }
                                continue;
                            }
                            (RowSelection::All, coordinator_columns::OffsetsView::U64(e)) => {
                                let mut prev = 0u64;
                                for (total, &end) in lengths.iter_mut().zip(e) {
                                    *total += end - prev;
                                    prev = end;
                                }
                                continue;
                            }
                            _ => {}
                        }
                    }
                    if let Some(values) = column.map_string_cycles(|_, s| Ok(s.len() as u64))? {
                        for (total, value) in lengths.iter_mut().zip(values) {
                            *total += value;
                        }
                    } else {
                        let read = column.string_reader();
                        for (row, total) in lengths.iter_mut().enumerate() {
                            let Some(s) = read(row) else {
                                return Ok(None);
                            };
                            *total += s.len() as u64;
                        }
                    }
                } else {
                    let count = |s: &[u8]| {
                        std::str::from_utf8(s)
                            .ok()
                            .map(|s| s.chars().count() as u64)
                    };
                    if let Some(values) = column.map_string_cycles(|_, s| Ok(count(s)))? {
                        for (total, value) in lengths.iter_mut().zip(values) {
                            let Some(value) = value else { return Ok(None) };
                            *total += value;
                        }
                    } else {
                        let read = column.string_reader();
                        for (row, total) in lengths.iter_mut().enumerate() {
                            let Some(value) = read(row).and_then(count) else {
                                return Ok(None);
                            };
                            *total += value;
                        }
                    }
                }
            }
            EvalExpr::Cast { caster, operand }
                if matches!(caster.result_type(), DataType::String) =>
            {
                let EvalExpr::Column(register) = operand.as_ref() else {
                    return Ok(None);
                };
                let column = block.column(*register)?;
                if !matches!(
                    column.data_type(),
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                ) {
                    return Ok(None);
                }
                let Some(native) = uint_input(column) else {
                    return Ok(None);
                };
                add_uint_decimal_digits(native, &mut lengths);
            }
            EvalExpr::Func { kernel, args, .. } => {
                let is_to_string_uint = kernel.signature().is_some_and(|(name, types, _)| {
                    name.eq_ignore_ascii_case("to_string")
                        && matches!(
                            types,
                            [DataType::UInt8
                                | DataType::UInt16
                                | DataType::UInt32
                                | DataType::UInt64]
                        )
                });
                if is_to_string_uint {
                    let [arg] = args.as_slice() else {
                        return Ok(None);
                    };
                    let owned;
                    let column = match arg {
                        EvalExpr::Column(register) => block.column(*register)?,
                        other => {
                            let Some(col) = eval_simple_uint_mod_column(other, block) else {
                                return Ok(None);
                            };
                            owned = col;
                            &owned
                        }
                    };
                    let Some(native) = uint_input(column) else {
                        return Ok(None);
                    };
                    add_uint_decimal_digits(native, &mut lengths);
                } else if !utf8
                    && kernel.signature().is_some_and(|(name, types, _)| {
                        name.eq_ignore_ascii_case("to_fixed_string")
                            && types.len() == 2
                            && types[0].is_string_or_fixed_string()
                    })
                    && let [EvalExpr::Column(register), EvalExpr::Literal(width_lit)] =
                        args.as_slice()
                    && let Some(width) = match width_lit {
                        Value::UInt64(w) if *w > 0 && *w <= usize::MAX as u64 => Some(*w as usize),
                        Value::Int64(w) if *w > 0 => Some(*w as usize),
                        _ => None,
                    }
                {
                    let column = block.column(*register)?;
                    let all_fit = if let Some(fits) =
                        column.map_string_cycles(|_, s| Ok(s.len() <= width))?
                    {
                        fits.into_iter().all(|ok| ok)
                    } else {
                        let read = column.string_reader();
                        (0..rows).all(|r| read(r).is_some_and(|s| s.len() <= width))
                    };
                    if !all_fit {
                        return Ok(None);
                    }
                    constant += width as u64;
                } else {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        }
    }
    if constant != 0 {
        for total in &mut lengths {
            *total += constant;
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(lengths)))))
}

fn add_uint_decimal_digits(input: UIntInput<'_>, out: &mut [u64]) {
    macro_rules! add_slice {
        ($slice:expr, $sel:expr) => {
            if let Some(dense) = $sel.contiguous($slice) {
                for (total, &v) in out.iter_mut().zip(dense) {
                    *total += decimal_digits_u64(u64::from(v));
                }
            } else {
                for (row, total) in out.iter_mut().enumerate() {
                    *total += decimal_digits_u64(u64::from($slice[$sel.source_row(row)]));
                }
            }
        };
    }
    match input {
        UIntInput::Buffer(s, sel) => add_slice!(s, sel),
        UIntInput::Constant(v) => {
            let d = decimal_digits_u64(v);
            for total in out {
                *total += d;
            }
        }
        UIntInput::View(view, sel) => match view {
            ColumnView::UInt8(s) => add_slice!(s, sel),
            ColumnView::UInt16(s) => add_slice!(s, sel),
            ColumnView::UInt32(s) => add_slice!(s, sel),
            ColumnView::UInt64(s) => add_slice!(s, sel),
            _ => {
                for (row, total) in out.iter_mut().enumerate() {
                    if let Some(v) = view.as_u64(sel.source_row(row)) {
                        *total += decimal_digits_u64(v);
                    }
                }
            }
        },
    }
}

fn eval_simple_uint_mod_column(expr: &EvalExpr, block: &Block) -> Option<Column> {
    let EvalExpr::Arith {
        op: coordinator_types::ArithmeticOp::Modulo,
        left,
        right,
        ..
    } = expr
    else {
        return None;
    };
    let (EvalExpr::Column(reg), EvalExpr::Literal(Value::UInt64(divisor))) =
        (left.as_ref(), right.as_ref())
    else {
        return None;
    };
    let d = *divisor;
    if d == 0 {
        return None;
    }
    let col = block.column(*reg).ok()?;
    let (buf, sel) = col.buffer()?;
    let view = buf.view();
    if view.nulls.is_some() {
        return None;
    }
    let ColumnView::UInt64(vs) = view.values else {
        return None;
    };
    let dense = sel.contiguous(vs)?;
    let vals: Vec<u64> = dense.iter().map(|&v| v % d).collect();
    Some(Column::new(Arc::new(ColumnBuffer::from_u64(vals))))
}
struct PaddedUintSpec<'a> {
    prefix: Vec<u8>,
    suffix: Vec<u8>,
    expr: &'a EvalExpr,
    ty: DataType,
    width: usize,
    pad_byte: u8,
    left: bool,
}

fn match_padded_uint_call<'a>(
    name: &str,
    pad_args: &'a [EvalExpr],
) -> Option<(&'a EvalExpr, DataType, usize, u8, bool)> {
    if !matches!(name, "left_pad" | "right_pad") || !(2..=3).contains(&pad_args.len()) {
        return None;
    }
    let width = match &pad_args[1] {
        EvalExpr::Literal(Value::UInt64(w)) => usize::try_from(*w).ok()?,
        EvalExpr::Literal(Value::Int64(w)) if *w >= 0 => usize::try_from(*w).ok()?,
        _ => return None,
    };
    if width > 4096 {
        return None;
    }
    let pad_byte = match pad_args.get(2) {
        None => b' ',
        Some(EvalExpr::Literal(Value::String(p))) => match p.as_ref() {
            [] => b' ',
            [b] => *b,
            _ => return None,
        },
        _ => return None,
    };
    let EvalExpr::Func {
        kernel: ts_kernel,
        args: ts_args,
        ..
    } = &pad_args[0]
    else {
        return None;
    };
    let Some(("to_string", [arg_ty], _)) = ts_kernel.signature() else {
        return None;
    };
    if ts_args.len() != 1
        || arg_ty.holds_null()
        || !matches!(
            arg_ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    {
        return None;
    }
    Some((
        &ts_args[0],
        arg_ty.clone(),
        width,
        pad_byte,
        name == "left_pad",
    ))
}

fn match_padded_uint_concat<'a>(args: &'a [EvalExpr]) -> Option<PaddedUintSpec<'a>> {
    let mut prefix = Vec::new();
    let mut suffix = Vec::new();
    let mut found: Option<(&'a EvalExpr, DataType, usize, u8, bool)> = None;
    for arg in args {
        if let EvalExpr::Literal(Value::String(s)) = arg {
            if found.is_none() {
                prefix.extend_from_slice(s);
            } else {
                suffix.extend_from_slice(s);
            }
            continue;
        }
        if found.is_some() {
            return None;
        }
        let EvalExpr::Func {
            kernel,
            args: pad_args,
            ..
        } = arg
        else {
            return None;
        };
        let (name, _, _) = kernel.signature()?;
        found = Some(match_padded_uint_call(name, pad_args)?);
    }
    let (expr, ty, width, pad_byte, left) = found?;
    Some(PaddedUintSpec {
        prefix,
        suffix,
        expr,
        ty,
        width,
        pad_byte,
        left,
    })
}

/**
 * Direct BCD-to-UUID block fast path for `to_uuid(concat(prefix, left_pad(to_string(uint), W, '0')))`.
 *
 * When every value fits in `W` decimal digits (`< 10^W`) and the padded field occupies the
 * trailing hex digits of a valid 32- or 36-char UUID template, encodes each row's exact 128-bit
 * UUID directly in registers without allocating `to_string`, `left_pad`, or `concat` buffers.
 */
pub(super) fn constructed_uuid_from_padded_uint(
    doc: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let EvalExpr::Func { kernel, args, .. } = doc else {
        return Ok(None);
    };
    if !kernel
        .signature()
        .is_some_and(|(name, ..)| name == "concat")
    {
        return Ok(None);
    }
    let Some(spec) = match_padded_uint_concat(args) else {
        return Ok(None);
    };
    // Require a pure, infallible source expression because the loop below may fall back to the
    // regular evaluator if any row reaches `10^width`, and must not double-evaluate side effects.
    if !matches!(spec.expr, EvalExpr::Column(_) | EvalExpr::Literal(_)) {
        return Ok(None);
    }
    if !spec.left || spec.pad_byte != b'0' || !spec.suffix.is_empty() || spec.width == 0 {
        return Ok(None);
    }
    let total_len = spec.prefix.len() + spec.width;
    let valid_tail = match total_len {
        36 => spec.width <= 12 && spec.prefix.get(8) == Some(&b'-'),
        32 => spec.width <= 16,
        _ => false,
    };
    if !valid_tail {
        return Ok(None);
    }
    let mut template = Vec::with_capacity(total_len);
    template.extend_from_slice(&spec.prefix);
    template.resize(total_len, b'0');
    let Ok(base) = coordinator_types::read_uuid(&template) else {
        return Ok(None);
    };
    let limit = 10u64.pow(spec.width as u32);
    let col = eval_block(spec.expr, &spec.ty, block, ctx)?;
    let n = block.rows();
    static BCD2: [u8; 100] = {
        let mut t = [0u8; 100];
        let mut i = 0;
        while i < 100 {
            t[i] = (((i / 10) << 4) | (i % 10)) as u8;
            i += 1;
        }
        t
    };
    #[inline]
    fn encode_bcd_u64(mut x: u64) -> u64 {
        let mut out = 0u64;
        let mut shift = 0u32;
        while x >= 100 {
            let rem = (x % 100) as usize;
            x /= 100;
            out |= u64::from(BCD2[rem]) << shift;
            shift += 8;
        }
        if x > 0 {
            out |= u64::from(BCD2[x as usize]) << shift;
        }
        out
    }
    let mut uuids = Vec::with_capacity(n);
    if let Some((buf, sel)) = col.buffer()
        && buf.view().nulls.is_none()
    {
        macro_rules! encode_slice {
            ($slice:expr) => {
                if let Some(dense) = sel.contiguous($slice) {
                    for &raw in dense {
                        let v = u64::from(raw);
                        if v >= limit {
                            return Ok(None);
                        }
                        uuids.push(base | u128::from(encode_bcd_u64(v)));
                    }
                } else {
                    for r in 0..n {
                        let v = u64::from($slice[sel.source_row(r)]);
                        if v >= limit {
                            return Ok(None);
                        }
                        uuids.push(base | u128::from(encode_bcd_u64(v)));
                    }
                }
            };
        }
        match buf.view().values {
            ColumnView::UInt8(v) => encode_slice!(v),
            ColumnView::UInt16(v) => encode_slice!(v),
            ColumnView::UInt32(v) => encode_slice!(v),
            ColumnView::UInt64(v) => encode_slice!(v),
            _ => return Ok(None),
        }
    } else {
        for r in 0..n {
            let Some(v) = col.as_u64(r) else {
                return Ok(None);
            };
            if v >= limit {
                return Ok(None);
            }
            uuids.push(base | u128::from(encode_bcd_u64(v)));
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_uuids(
        uuids.into_iter().map(Ok),
    )?))))
}

/**
 * Single-pass fused block builder for `concat(prefix, left_pad|right_pad(to_string(uint), W, c), suffix)`
 * and `concat(prefix, to_string(uint), suffix)`.
 *
 * Eliminates intermediate `to_string` and `left_pad` string columns while preserving exact
 * padding and truncation semantics. Small-domain plain integer concats (`0..=255`) emit a
 * compact `u8`-indexed dictionary column so downstream grouping/filtering avoids per-row hashing.
 */
pub(super) fn fused_concat_padded_uint(
    args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if let Some(spec) = match_padded_uint_concat(args) {
        return Ok(Some(eval_padded_uint(&spec, block, ctx)?));
    }
    fused_concat_plain_uint(args, block, ctx)
}

#[inline]
fn fmt_u64_dec(mut v: u64, dst: &mut [u8; 20]) -> &[u8] {
    static DEC2: &[u8; 200] = b"0001020304050607080910111213141516171819\
        2021222324252627282930313233343536373839\
        4041424344454647484950515253545556575859\
        6061626364656667686970717273747576777879\
        8081828384858687888990919293949596979899";
    let mut pos = 20usize;
    while v >= 100 {
        let rem = ((v % 100) as usize) * 2;
        v /= 100;
        pos -= 2;
        dst[pos] = DEC2[rem];
        dst[pos + 1] = DEC2[rem + 1];
    }
    if v >= 10 {
        let rem = (v as usize) * 2;
        pos -= 2;
        dst[pos] = DEC2[rem];
        dst[pos + 1] = DEC2[rem + 1];
    } else {
        pos -= 1;
        dst[pos] = b'0' + v as u8;
    }
    &dst[pos..]
}

fn match_to_string_uint(expr: &EvalExpr) -> Option<(&EvalExpr, DataType)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    let Some(("to_string", [arg_ty], _)) = kernel.signature() else {
        return None;
    };
    if args.len() != 1
        || arg_ty.holds_null()
        || !matches!(
            arg_ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    {
        return None;
    }
    Some((&args[0], arg_ty.clone()))
}

/**
 * When a non-null unsigned integer column (`UInt8..UInt64`) has all values in `0..=255`
 * over a block of `>= 256` rows, build a compact `u8`-indexed `DataType::String` dictionary
 * by formatting each distinct value at most once instead of once per row.
 */
fn try_build_small_uint_dict(
    col: &Column,
    n: usize,
    mut format_val: impl FnMut(u8, &mut Vec<u8>),
) -> Option<Column> {
    if n < 256 {
        return None;
    }
    let (cbuf, sel) = col.buffer()?;
    let view = cbuf.view();
    if view.nulls.is_some() {
        return None;
    }
    let mut seen = [u16::MAX; 256];
    let mut dict_vals: Vec<u8> = Vec::new();
    let mut codes: Vec<u8> = Vec::with_capacity(n);
    macro_rules! scan_small {
        ($vals:expr, $always_fits:expr) => {{
            let vals = $vals;
            if let Some(slice) = sel.contiguous(vals) {
                for &raw in slice {
                    let v = u64::from(raw);
                    if !$always_fits && v > 255 {
                        return None;
                    }
                    let idx = v as usize;
                    let slot = seen[idx];
                    if slot != u16::MAX {
                        codes.push(slot as u8);
                    } else {
                        let c = dict_vals.len() as u8;
                        seen[idx] = u16::from(c);
                        dict_vals.push(v as u8);
                        codes.push(c);
                    }
                }
            } else {
                for row in 0..n {
                    let v = u64::from(vals[sel.source_row(row)]);
                    if !$always_fits && v > 255 {
                        return None;
                    }
                    let idx = v as usize;
                    let slot = seen[idx];
                    if slot != u16::MAX {
                        codes.push(slot as u8);
                    } else {
                        let c = dict_vals.len() as u8;
                        seen[idx] = u16::from(c);
                        dict_vals.push(v as u8);
                        codes.push(c);
                    }
                }
            }
        }};
    }
    match view.values {
        ColumnView::UInt8(vals) => scan_small!(vals, true),
        ColumnView::UInt16(vals) => scan_small!(vals, false),
        ColumnView::UInt32(vals) => scan_small!(vals, false),
        ColumnView::UInt64(vals) => scan_small!(vals, false),
        _ => return None,
    }
    let keys = ColumnBuffer::from_string_rows(dict_vals.len(), |row, out| {
        format_val(dict_vals[row], out);
    });
    Some(Column::new(Arc::new(ColumnBuffer::from_string_dict_u8(
        keys, codes,
    ))))
}

fn fused_concat_plain_uint(
    args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let mut prefix = Vec::new();
    let mut suffix = Vec::new();
    let mut found: Option<(&EvalExpr, DataType)> = None;
    for arg in args {
        if let EvalExpr::Literal(Value::String(s)) = arg {
            if found.is_none() {
                prefix.extend_from_slice(s);
            } else {
                suffix.extend_from_slice(s);
            }
            continue;
        }
        if found.is_some() {
            return Ok(None);
        }
        let Some(matched) = match_to_string_uint(arg) else {
            return Ok(None);
        };
        found = Some(matched);
    }
    let Some((expr, ty)) = found else {
        return Ok(None);
    };
    let col = eval_block(expr, &ty, block, ctx)?;
    let n = block.rows();
    let prefix = prefix.as_slice();
    let suffix = suffix.as_slice();
    let mut digits = [0u8; 20];
    if let Some(dict_col) = try_build_small_uint_dict(&col, n, |v, out| {
        out.extend_from_slice(prefix);
        out.extend_from_slice(fmt_u64_dec(u64::from(v), &mut digits));
        out.extend_from_slice(suffix);
    }) {
        return Ok(Some(dict_col));
    }
    let buf = if let Some((cbuf, sel)) = col.buffer()
        && cbuf.view().nulls.is_none()
        && let ColumnView::UInt64(vals) = cbuf.view().values
    {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            out.extend_from_slice(fmt_u64_dec(vals[sel.source_row(row)], &mut digits));
            out.extend_from_slice(suffix);
        })
    } else {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            let v = col.as_u64(row).expect("non-null unsigned column");
            out.extend_from_slice(fmt_u64_dec(v, &mut digits));
            out.extend_from_slice(suffix);
        })
    };
    Ok(Some(Column::new(Arc::new(buf))))
}

/**
 * Single-pass fused block builder for standalone `left_pad|right_pad(to_string(uint), W, c)`.
 *
 * Avoids materializing an intermediate `to_string` column and UTF-8 char-counting pass.
 */
pub(super) fn fused_standalone_padded_uint(
    name: &str,
    args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some((expr, ty, width, pad_byte, left)) = match_padded_uint_call(name, args) else {
        return Ok(None);
    };
    let spec = PaddedUintSpec {
        prefix: Vec::new(),
        suffix: Vec::new(),
        expr,
        ty,
        width,
        pad_byte,
        left,
    };
    Ok(Some(eval_padded_uint(&spec, block, ctx)?))
}

fn eval_padded_uint(
    spec: &PaddedUintSpec<'_>,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let col = eval_block(spec.expr, &spec.ty, block, ctx)?;
    let n = block.rows();
    let width = spec.width;
    let pad = spec.pad_byte;
    let left = spec.left;
    let prefix = spec.prefix.as_slice();
    let suffix = spec.suffix.as_slice();
    let mut digits = [0u8; 20];
    if let Some(dict_col) = try_build_small_uint_dict(&col, n, |v, out| {
        out.extend_from_slice(prefix);
        let text = fmt_u64_dec(u64::from(v), &mut digits);
        let used = width.min(text.len());
        let padding = width - used;
        if left {
            out.resize(out.len() + padding, pad);
        }
        out.extend_from_slice(&text[..used]);
        if !left {
            out.resize(out.len() + padding, pad);
        }
        out.extend_from_slice(suffix);
    }) {
        return Ok(dict_col);
    }
    let buf = if let Some((cbuf, sel)) = col.buffer()
        && cbuf.view().nulls.is_none()
        && let ColumnView::UInt64(vals) = cbuf.view().values
    {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            let text = fmt_u64_dec(vals[sel.source_row(row)], &mut digits);
            let used = width.min(text.len());
            let padding = width - used;
            if left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(&text[..used]);
            if !left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(suffix);
        })
    } else {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            let v = col.as_u64(row).expect("non-null unsigned column");
            let text = fmt_u64_dec(v, &mut digits);
            let used = width.min(text.len());
            let padding = width - used;
            if left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(&text[..used]);
            if !left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(suffix);
        })
    };
    Ok(Column::new(Arc::new(buf)))
}
/** Encode only the nibbles requested by a constant byte slice of a binary hex string. */
pub(super) fn hex_slice(
    slice: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let [
        EvalExpr::Func {
            kernel,
            args: inputs,
            ..
        },
        EvalExpr::Literal(offset),
        EvalExpr::Literal(length),
    ] = args
    else {
        return Ok(None);
    };
    let Some(("hex_encode", [source_ty @ (DataType::String | DataType::FixedString(_))], _)) =
        kernel.signature()
    else {
        return Ok(None);
    };
    let [source] = inputs.as_slice() else {
        return Ok(None);
    };
    if ty != &DataType::String || slice.slice_length().is_none() {
        return Ok(None);
    }
    let position = |v: &Value| match v {
        Value::UInt64(x) if *x <= i64::MAX as u64 => usize::try_from(*x).ok(),
        Value::Int64(x) => usize::try_from(*x).ok(),
        _ => None,
    };
    let (Some(start), Some(length)) = (
        position(offset).and_then(|n| n.checked_sub(1)),
        position(length),
    ) else {
        return Ok(None);
    };
    let input = eval_block(source, source_ty, block, ctx)?;
    let read = input.string_reader();
    if start % 2 == 0 && length == 2 && block.rows() >= 1024 {
        // Every complete byte has one of 256 hex spellings. Index their shared
        // strings so grouping can evaluate each spelling once per block.
        static HEX: std::sync::OnceLock<Arc<ColumnBuffer>> = std::sync::OnceLock::new();
        let dictionary = HEX.get_or_init(|| {
            Arc::new(ColumnBuffer::from_string_rows(257, |i, out| {
                if let Ok(byte) = u8::try_from(i) {
                    out.extend_from_slice(&coordinator_types::hex_pair(byte));
                }
            }))
        });
        let offset = start / 2;
        let indices: Vec<u32> = if let Some((buffer, selection)) = input.buffer()
            && let ColumnView::Fixed { width, bytes, .. } = buffer.view().values
        {
            if offset >= width {
                return Ok(Some(Column::constant(
                    ty.clone(),
                    Value::string(b""),
                    block.rows(),
                )));
            }
            (0..block.rows())
                .map(|row| u32::from(bytes[selection.source_row(row) * width + offset]))
                .collect()
        } else {
            (0..block.rows())
                .map(|row| {
                    read(row)
                        .expect("binary hex source")
                        .get(offset)
                        .map_or(256, |&b| u32::from(b))
                })
                .collect()
        };
        return Ok(Some(
            Column::new(Arc::clone(dictionary)).selected(RowSelection::indices(indices)),
        ));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(block.rows());
    if start % 2 == 0 && length == 2 {
        for row in 0..block.rows() {
            let value = read(row).expect("binary hex source");
            match value.get(start / 2) {
                Some(&byte) => output.push_bytes(&coordinator_types::hex_pair(byte))?,
                None => output.push_bytes(&[])?,
            }
        }
    } else {
        let mut bytes = Vec::new();
        let stop = start.saturating_add(length).div_ceil(2);
        for row in 0..block.rows() {
            let value = read(row).expect("binary hex source");
            bytes.clear();
            for &byte in value
                .get(start / 2..stop.min(value.len()))
                .unwrap_or_default()
            {
                bytes.extend_from_slice(&coordinator_types::hex_pair(byte));
            }
            let first = (start % 2).min(bytes.len());
            output.push_bytes(&bytes[first..first + length.min(bytes.len() - first)])?;
        }
    }
    Ok(Some(Column::new(Arc::new(output))))
}
/** The positive, constant index of a one-byte split needs only the requested token.
Zero, negative indices, optional limits and nullable overloads use their bound kernels. */
pub(super) fn split_element(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let (element, args, convert) = if ty == &DataType::UInt64
        && kernel.signature().is_some_and(|(name, types, _)| {
            name.eq_ignore_ascii_case("to_uint64") && types == [DataType::String]
        })
        && let [
            EvalExpr::Func {
                kernel: inner,
                args: values,
                ..
            },
        ] = args
    {
        (inner.as_ref(), values.as_slice(), Some(kernel))
    } else if ty == &DataType::String {
        (kernel, args, None)
    } else {
        return Ok(None);
    };
    if !element
        .signature()
        .is_some_and(|(name, _, _)| name.eq_ignore_ascii_case("array_element"))
    {
        return Ok(None);
    }
    let [
        EvalExpr::Func { kernel, args, .. },
        EvalExpr::Literal(index),
    ] = args
    else {
        return Ok(None);
    };
    let Some((name, types, _)) = kernel.signature() else {
        return Ok(None);
    };
    let [EvalExpr::Literal(separator), text] = args.as_slice() else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("split_by_char") || types != [DataType::String, DataType::String]
    {
        return Ok(None);
    }
    let Some(&[separator]) = separator.as_bytes() else {
        return Ok(None);
    };
    let Some(index) = index
        .as_u64()
        .or_else(|| index.as_i64().and_then(|i| u64::try_from(i).ok()))
        .and_then(|i| i.checked_sub(1))
        .and_then(|i| usize::try_from(i).ok())
    else {
        return Ok(None);
    };
    if !separator.is_ascii_digit()
        && let Some(column) =
            try_eval_split_concat_uint_token(text, separator, index, convert.is_some(), block, ctx)?
    {
        return Ok(Some(column));
    }
    let text = eval_block(text, &DataType::String, block, ctx)?;
    let read = text.string_reader();
    let token = |row| {
        read(row)
            .expect("split text")
            .split(|&b| b == separator)
            .nth(index)
            .unwrap_or_default()
    };
    if let Some(convert) = convert {
        let mut numbers = Vec::with_capacity(block.rows());
        for row in 0..block.rows() {
            let bytes = token(row);
            let value = match coordinator_types::short_unsigned(bytes) {
                Some(value) => value,
                None => convert
                    .call(&[Value::string(bytes)], ctx)?
                    .as_u64()
                    .ok_or_else(|| {
                        Error::internal("unsigned conversion returned a different type")
                    })?,
            };
            numbers.push(value);
        }
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(numbers)))));
    }
    let mut out = ColumnBuffer::new(ty);
    out.reserve(block.rows());
    for row in 0..block.rows() {
        out.push_bytes(token(row))?;
    }
    Ok(Some(Column::new(Arc::new(out))))
}

/**
 * Algebraic extraction for `split_by_char(sep, concat(...))[k]` (and `to_uint64(...)`)
 * when a non-digit separator partitions `concat` into parts with statically known separator
 * counts and the `k`-th token falls exclusively on a `to_string(uint)` part.
 */
fn try_eval_split_concat_uint_token(
    text: &EvalExpr,
    separator: u8,
    target_token: usize,
    as_u64: bool,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let EvalExpr::Func { kernel, args, .. } = text else {
        return Ok(None);
    };
    if !kernel
        .signature()
        .is_some_and(|(name, ..)| name == "concat")
    {
        return Ok(None);
    }
    // Never skip evaluating other `concat(...)` arguments if any argument could throw or
    // have side effects (e.g. `to_string(int_div(1, 0))` or `nextval(...)`).
    let all_infallible = args.iter().all(|arg| match arg {
        EvalExpr::Literal(Value::String(_)) | EvalExpr::Column(_) => true,
        _ => match_to_string_uint(arg)
            .is_some_and(|(inner, _)| matches!(inner, EvalExpr::Column(_) | EvalExpr::Literal(_))),
    });
    if !all_infallible {
        return Ok(None);
    }
    // Track exact token index across `concat` parts. `at_boundary` is true when the immediately
    // preceding character was `separator` (or start-of-string), meaning the next part starts a
    // clean token with no preceding characters in the same token.
    let mut current_token = 0usize;
    let mut at_boundary = true;
    let mut candidate: Option<(&EvalExpr, DataType)> = None;
    for part in args {
        if let Some((inner, inner_ty)) = candidate.take() {
            // Confirm the candidate `to_string(uint)` part is terminated by `separator`!
            let EvalExpr::Literal(Value::String(s)) = part else {
                return Ok(None);
            };
            if s.first() != Some(&separator) {
                return Ok(None);
            }
            return eval_extracted_uint_token(inner, &inner_ty, as_u64, block, ctx).map(Some);
        }
        match part {
            EvalExpr::Literal(Value::String(s)) => {
                if s.is_empty() {
                    continue;
                }
                let seps = s.iter().filter(|&&b| b == separator).count();
                current_token += seps;
                at_boundary = s.last() == Some(&separator);
            }
            _ if let Some((inner, inner_ty)) = match_to_string_uint(part) => {
                if current_token == target_token && at_boundary {
                    candidate = Some((inner, inner_ty));
                }
                at_boundary = false;
            }
            EvalExpr::Column(reg) => {
                let col = block.column(*reg)?;
                if *col.data_type() != DataType::String {
                    return Ok(None);
                }
                let Some((buf, _)) = col.buffer() else {
                    return Ok(None);
                };
                let view = buf.view();
                if view.nulls.is_some() {
                    return Ok(None);
                }
                let ColumnView::Strings { ends, bytes } = view.values else {
                    return Ok(None);
                };
                let Some(cycles) = buf.string_cycles() else {
                    return Ok(None);
                };
                let mut uniform_seps: Option<usize> = None;
                let mut uniform_ends_sep: Option<bool> = None;
                for cycle in cycles {
                    for p in 0..cycle.period {
                        let row = cycle.start + p;
                        let start = if row == 0 { 0 } else { ends.end(row - 1) };
                        let s = &bytes[start..ends.end(row)];
                        if s.is_empty() {
                            return Ok(None);
                        }
                        let seps = s.iter().filter(|&&b| b == separator).count();
                        let ends_sep = s.last() == Some(&separator);
                        match uniform_seps {
                            None => uniform_seps = Some(seps),
                            Some(prev) if prev != seps => return Ok(None),
                            _ => {}
                        }
                        match uniform_ends_sep {
                            None => uniform_ends_sep = Some(ends_sep),
                            Some(prev) if prev != ends_sep => return Ok(None),
                            _ => {}
                        }
                    }
                }
                let (Some(seps), Some(ends_sep)) = (uniform_seps, uniform_ends_sep) else {
                    return Ok(None);
                };
                current_token += seps;
                at_boundary = ends_sep;
            }
            _ => return Ok(None),
        }
        if current_token > target_token && candidate.is_none() {
            return Ok(None);
        }
    }
    if let Some((inner, inner_ty)) = candidate {
        return eval_extracted_uint_token(inner, &inner_ty, as_u64, block, ctx).map(Some);
    }
    Ok(None)
}

fn eval_extracted_uint_token(
    inner: &EvalExpr,
    inner_ty: &DataType,
    as_u64: bool,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let col = eval_block(inner, inner_ty, block, ctx)?;
    if as_u64 {
        if *inner_ty == DataType::UInt64 {
            return Ok(col);
        }
        let n = block.rows();
        let vals: Vec<u64> = (0..n)
            .map(|r| col.as_u64(r).expect("non-null unsigned column"))
            .collect();
        return Ok(Column::new(Arc::new(ColumnBuffer::from_u64(vals))));
    }
    let n = block.rows();
    let mut digits = [0u8; 20];
    let buf = ColumnBuffer::from_string_rows(n, |row, out| {
        let v = col.as_u64(row).expect("non-null unsigned column");
        out.extend_from_slice(fmt_u64_dec(v, &mut digits));
    });
    Ok(Column::new(Arc::new(buf)))
}

/** Recognize the bytewise string overload with a non-NULL constant prefix. */
pub fn constant_string_prefix(expr: &EvalExpr) -> Option<(&EvalExpr, &[u8])> {
    match constant_string_affix(expr)? {
        (subject, StringAffix::Prefix(prefix)) => Some((subject, prefix)),
        _ => None,
    }
}

pub(super) enum StringAffix<'a> {
    Prefix(&'a [u8]),
    Suffix(&'a [u8]),
}

impl StringAffix<'_> {
    pub(super) fn matches(&self, value: &[u8]) -> bool {
        match self {
            Self::Prefix(bytes) => value.starts_with(bytes),
            Self::Suffix(bytes) => value.ends_with(bytes),
        }
    }
}

pub(super) fn constant_string_affix(expr: &EvalExpr) -> Option<(&EvalExpr, StringAffix<'_>)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    let (name, types, _) = kernel.signature()?;
    let [subject, EvalExpr::Literal(literal)] = args.as_slice() else {
        return None;
    };
    let affix = if name.eq_ignore_ascii_case("starts_with") {
        StringAffix::Prefix(literal.as_bytes()?)
    } else if name.eq_ignore_ascii_case("ends_with") {
        StringAffix::Suffix(literal.as_bytes()?)
    } else {
        return None;
    };
    types
        .iter()
        .all(|ty| ty.remove_nullable().is_string_or_fixed_string())
        .then_some((subject, affix))
}
pub(super) fn concat(left: &Column, right: &Column, ty: &DataType, rows: usize) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        if left.is_null(row) || right.is_null(row) {
            output.push_default();
            continue;
        }
        match (left.as_bytes(row), right.as_bytes(row)) {
            (Some(a), Some(b)) => output.push_parts([a, b])?,
            _ => {
                let lv = left.value(row)?;
                let rv = right.value(row)?;
                let a = lv.as_bytes().unwrap_or_default();
                let b = rv.as_bytes().unwrap_or_default();
                output.push_parts([a, b])?;
            }
        }
    }
    Ok(Column::new(Arc::new(output)))
}
