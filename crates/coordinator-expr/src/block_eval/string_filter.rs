/*! Evaluate a deterministic predicate on the representative rows of a repeated string block. */

use super::*;

/** A single source string determines the value of these calls when all remaining
 * arguments are literals. Subqueries and other expressions use normal evaluation. */
fn string_source(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Column(register) => Some(*register),
        EvalExpr::Func { kernel, args, .. } => {
            let (name, _, _) = kernel.signature()?;
            let (source, rest) = args.split_first()?;
            if matches!(
                name,
                "lower"
                    | "upper"
                    | "left"
                    | "right"
                    | "length"
                    | "length_utf8"
                    | "starts_with"
                    | "ends_with"
                    | "position"
                    | "position_case_insensitive"
            ) && rest.iter().all(|arg| matches!(arg, EvalExpr::Literal(_)))
            {
                string_source(source)
            } else {
                None
            }
        }
        _ => None,
    }
}

pub(super) fn evaluate(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    // Compare the borrowed suffix directly when its byte width is fixed for
    // the block. This avoids copying one String value per row just to compare it.
    if *ty == DataType::UInt8
        && let EvalExpr::Func { kernel, args, .. } = expr
        && let [
            EvalExpr::Column(text),
            EvalExpr::Func {
                kernel: inner,
                args: suffix,
                ..
            },
        ] = args.as_slice()
        && kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "ends_with")
        && inner
            .signature()
            .is_some_and(|(name, _, _)| name == "right")
        && let [EvalExpr::Column(source), EvalExpr::Literal(width)] = suffix.as_slice()
        && let Some(width) = match width {
            Value::Int64(n) if *n >= 0 => Some(*n as usize),
            Value::UInt64(n) if *n <= i64::MAX as u64 => Some(*n as usize),
            _ => None,
        }
    {
        let (text, source) = (block.column(*text)?, block.column(*source)?);
        if text.data_type() == &DataType::String && source.data_type() == &DataType::String {
            let (text, source) = (text.string_reader(), source.string_reader());
            let flags = (0..block.rows())
                .map(|row| {
                    let source = source(row).expect("String suffix source");
                    let suffix = &source[source.len().saturating_sub(width)..];
                    u8::from(text(row).expect("String input").ends_with(suffix))
                })
                .collect();
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                ty, flags,
            )?))));
        }
    }
    let source = match expr {
        EvalExpr::Compare { left, right, .. } => match (left.as_ref(), right.as_ref()) {
            (call @ EvalExpr::Func { .. }, EvalExpr::Literal(_))
            | (EvalExpr::Literal(_), call @ EvalExpr::Func { .. }) => string_source(call),
            _ => None,
        },
        EvalExpr::Like {
            subject,
            prepared: Some(_),
            ..
        } if matches!(subject.as_ref(), EvalExpr::Column(_)) => string_source(subject),
        EvalExpr::Func { .. } => string_source(expr),
        _ => None,
    };
    let Some(source) = source else {
        return Ok(None);
    };
    let column = block.column(source)?;
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    let Some(cycles) = buffer.string_cycles() else {
        return Ok(None);
    };
    let visible = match selection {
        RowSelection::All => 0..buffer.len(),
        RowSelection::Range { start, end } => *start as usize..*end as usize,
        RowSelection::Indices(_) => return Ok(None),
    };

    let mut representatives = Vec::new();
    let mut runs = Vec::new();
    for cycle in cycles {
        let start = visible.start.max(cycle.start);
        let end = visible.end.min(cycle.end);
        if end <= start {
            continue;
        }
        let len = end - start;
        let distinct = len.min(cycle.period);
        if representatives.len() + distinct > block.rows() / 4 {
            return Ok(None);
        }
        let first = start - visible.start;
        representatives.extend((first..first + distinct).map(|row| row as u32));
        runs.push((distinct, len));
    }
    let reduced = block.selected(RowSelection::indices(representatives))?;
    let mask = eval_block(expr, ty, &reduced, ctx)?;
    let flags: Vec<u8> = (0..reduced.rows())
        .map(|i| u8::from(mask.truth(i) == Some(true)))
        .collect();
    if let Some((&first, rest)) = flags.split_first()
        && rest.iter().all(|&value| value == first)
    {
        return Ok(Some(Column::constant(
            ty.clone(),
            Value::UInt64(u64::from(first)),
            block.rows(),
        )));
    }
    let mut expanded = Vec::with_capacity(block.rows());
    let mut offset = 0;
    for (period, len) in runs {
        let base = expanded.len();
        expanded.extend_from_slice(&flags[offset..offset + period]);
        offset += period;
        while expanded.len() - base < len {
            let copied = expanded.len() - base;
            expanded.extend_from_within(base..base + copied.min(len - copied));
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
        ty, expanded,
    )?))))
}
