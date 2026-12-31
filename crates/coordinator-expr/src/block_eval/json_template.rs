/*!
 * Block fast paths for JSON extraction, path lookup, length, and validation on constructed templates.
 */

use super::numeric::dense_f64;
use super::*;

/** Read a single field directly when the literal delimiters and the column values
 * prove that concatenation produces a valid JSON object with exactly that field. */
pub(super) fn constructed_json_field(
    name: &str,
    inputs: &[EvalExpr],
    key: &[u8],
    block: &Block,
) -> Result<Option<Column>> {
    let [
        EvalExpr::Literal(Value::String(prefix)),
        value,
        EvalExpr::Literal(Value::String(suffix)),
    ] = inputs
    else {
        return Ok(None);
    };
    let quoted = name == "json_extract_string";
    let plain = |bytes: &[u8]| {
        bytes
            .iter()
            .all(|&b| (0x20..0x7f).contains(&b) && b != b'"' && b != b'\\')
    };
    let tail: &[u8] = if quoted { b"\":\"" } else { b"\":" };
    if !plain(key)
        || prefix
            .strip_prefix(b"{\"")
            .and_then(|s| s.strip_suffix(tail))
            != Some(key)
        || suffix.as_ref() != if quoted { b"\"}".as_slice() } else { b"}" }
    {
        return Ok(None);
    }
    if quoted {
        let EvalExpr::Column(r) = value else {
            return Ok(None);
        };
        let column = block.column(*r)?;
        if column.data_type() != &DataType::String {
            return Ok(None);
        }
        let read = column.string_reader();
        if (0..block.rows()).all(|row| read(row).is_some_and(plain)) {
            return Ok(Some(column.clone()));
        }
    } else if let EvalExpr::Func { kernel, args, .. } = value
        && let Some(("to_string", [DataType::Float64], _)) = kernel.signature()
        && let [EvalExpr::Column(r)] = args.as_slice()
        && let column = block.column(*r)?
        && let Some(values) = dense_f64(column)
    {
        // The native formatter round-trips finite numbers. Integral JSON tokens
        // in this range also convert exactly; unusual values use the full parser.
        if values
            .iter()
            .all(|v| v.abs() <= (1u64 << 53) as f64 && v.to_bits() != (-0.0f64).to_bits())
        {
            return Ok(Some(column.clone()));
        }
    }
    Ok(None)
}

enum JsonTemplatePart<'a> {
    Lit(&'a [u8]),
    IntSlot { expr: &'a EvalExpr, ty: DataType },
}

pub(super) enum JsonTemplateNode<'a> {
    Object(Vec<(Vec<u8>, JsonTemplateNode<'a>)>),
    IntSlot { expr: &'a EvalExpr, ty: DataType },
}

fn flatten_json_concat<'a>(expr: &'a EvalExpr, out: &mut Vec<JsonTemplatePart<'a>>) -> bool {
    match expr {
        EvalExpr::Literal(Value::String(bytes)) => {
            out.push(JsonTemplatePart::Lit(bytes));
            true
        }
        EvalExpr::Concat { left, right } => {
            flatten_json_concat(left, out) && flatten_json_concat(right, out)
        }
        EvalExpr::Func { kernel, args, .. } => match kernel.signature() {
            Some(("concat", _, _)) => args.iter().all(|arg| flatten_json_concat(arg, out)),
            Some(("to_string", [arg_ty], _))
                if args.len() == 1
                    && !arg_ty.holds_null()
                    && matches!(
                        arg_ty,
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                    ) =>
            {
                out.push(JsonTemplatePart::IntSlot {
                    expr: &args[0],
                    ty: arg_ty.clone(),
                });
                true
            }
            _ => false,
        },
        _ => false,
    }
}

/**
 * Parse a static `concat(...)` JSON object template whose dynamic parts are non-null
 * `to_string(integer)` expressions. Rejects duplicate keys, escapes, or invalid syntax so
 * structural queries (`json_extract_int`, `json_has_path`) match the full JSON parser exactly.
 */
pub(super) fn parse_json_int_template<'a>(expr: &'a EvalExpr) -> Option<JsonTemplateNode<'a>> {
    let mut parts = Vec::new();
    if !flatten_json_concat(expr, &mut parts) || parts.is_empty() {
        return None;
    }
    struct Cursor<'a, 'b> {
        parts: &'b [JsonTemplatePart<'a>],
        part_idx: usize,
        byte_idx: usize,
    }
    impl<'a, 'b> Cursor<'a, 'b> {
        fn skip_ws(&mut self) {
            while let Some(JsonTemplatePart::Lit(bytes)) = self.parts.get(self.part_idx) {
                while self.byte_idx < bytes.len()
                    && matches!(bytes[self.byte_idx], b' ' | b'\t' | b'\r' | b'\n')
                {
                    self.byte_idx += 1;
                }
                if self.byte_idx >= bytes.len() {
                    self.part_idx += 1;
                    self.byte_idx = 0;
                } else {
                    break;
                }
            }
        }
        fn next_byte(&mut self) -> Option<u8> {
            while let Some(JsonTemplatePart::Lit(bytes)) = self.parts.get(self.part_idx) {
                if self.byte_idx < bytes.len() {
                    let b = bytes[self.byte_idx];
                    self.byte_idx += 1;
                    if self.byte_idx >= bytes.len() {
                        self.part_idx += 1;
                        self.byte_idx = 0;
                    }
                    return Some(b);
                }
                self.part_idx += 1;
                self.byte_idx = 0;
            }
            None
        }
        fn peek_byte(&mut self) -> Option<u8> {
            self.skip_ws();
            match self.parts.get(self.part_idx) {
                Some(JsonTemplatePart::Lit(bytes)) => bytes.get(self.byte_idx).copied(),
                _ => None,
            }
        }
        fn parse_key(&mut self) -> Option<Vec<u8>> {
            self.skip_ws();
            if self.next_byte()? != b'"' {
                return None;
            }
            let mut key = Vec::new();
            loop {
                let b = self.next_byte()?;
                if b == b'"' {
                    std::str::from_utf8(&key).ok()?;
                    return Some(key);
                }
                if b == b'\\' || b < 0x20 {
                    return None;
                }
                key.push(b);
            }
        }
        fn parse_value(&mut self, depth: usize) -> Option<JsonTemplateNode<'a>> {
            if depth > 32 {
                return None;
            }
            self.skip_ws();
            match self.parts.get(self.part_idx)? {
                JsonTemplatePart::IntSlot { expr, ty } => {
                    let node = JsonTemplateNode::IntSlot {
                        expr,
                        ty: ty.clone(),
                    };
                    self.part_idx += 1;
                    self.byte_idx = 0;
                    Some(node)
                }
                JsonTemplatePart::Lit(_) => self.parse_object(depth + 1),
            }
        }
        fn parse_object(&mut self, depth: usize) -> Option<JsonTemplateNode<'a>> {
            self.skip_ws();
            if self.next_byte()? != b'{' {
                return None;
            }
            let mut entries: Vec<(Vec<u8>, JsonTemplateNode<'a>)> = Vec::new();
            if self.peek_byte() == Some(b'}') {
                self.next_byte();
                return Some(JsonTemplateNode::Object(entries));
            }
            loop {
                let key = self.parse_key()?;
                if entries.iter().any(|(existing, _)| existing == &key) {
                    return None;
                }
                self.skip_ws();
                if self.next_byte()? != b':' {
                    return None;
                }
                let val = self.parse_value(depth)?;
                entries.push((key, val));
                self.skip_ws();
                match self.next_byte()? {
                    b',' => continue,
                    b'}' => return Some(JsonTemplateNode::Object(entries)),
                    _ => return None,
                }
            }
        }
    }
    let mut cur = Cursor {
        parts: &parts,
        part_idx: 0,
        byte_idx: 0,
    };
    let root = cur.parse_object(0)?;
    cur.skip_ws();
    (cur.part_idx == parts.len()).then_some(root)
}

fn lookup_json_template<'a, 'b>(
    mut node: &'b JsonTemplateNode<'a>,
    path: &[&[u8]],
) -> Option<&'b JsonTemplateNode<'a>> {
    for &segment in path {
        match node {
            JsonTemplateNode::Object(entries) => {
                node = &entries.iter().find(|(k, _)| k.as_slice() == segment)?.1;
            }
            JsonTemplateNode::IntSlot { .. } => return None,
        }
    }
    Some(node)
}

fn literal_json_path(args: &[EvalExpr]) -> Option<Vec<&[u8]>> {
    args.iter()
        .map(|arg| match arg {
            EvalExpr::Literal(Value::String(s)) => Some(s.as_ref()),
            _ => None,
        })
        .collect()
}

fn eval_int_slot_to_i64(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let col = eval_block(expr, ty, block, ctx)?;
    if col.data_type() == &DataType::Int64 {
        return Ok(Some(col));
    }
    let n = block.rows();
    let mut out = Vec::with_capacity(n);
    if let Some((buf, sel)) = col.buffer()
        && buf.view().nulls.is_none()
    {
        macro_rules! widen {
            ($slice:expr, $conv:expr) => {
                if let Some(dense) = sel.contiguous($slice) {
                    out.extend(dense.iter().copied().map($conv));
                } else {
                    for r in 0..n {
                        out.push(($conv)($slice[sel.source_row(r)]));
                    }
                }
            };
        }
        match buf.view().values {
            ColumnView::UInt8(v) => widen!(v, i64::from),
            ColumnView::UInt16(v) => widen!(v, i64::from),
            ColumnView::UInt32(v) => widen!(v, i64::from),
            ColumnView::UInt64(v) => widen!(v, |u: u64| i64::try_from(u).unwrap_or(0)),
            ColumnView::Int8(v) => widen!(v, i64::from),
            ColumnView::Int16(v) => widen!(v, i64::from),
            ColumnView::Int32(v) => widen!(v, i64::from),
            ColumnView::Int64(v) => widen!(v, |x: i64| x),
            _ => return Ok(None),
        }
    } else {
        for r in 0..n {
            let v = match ty {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    col.as_i64(r).unwrap_or(0)
                }
                _ => col
                    .as_u64(r)
                    .and_then(|u| i64::try_from(u).ok())
                    .unwrap_or(0),
            };
            out.push(v);
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(out)))))
}

fn all_int_slots_infallible(node: &JsonTemplateNode<'_>, block: &Block) -> bool {
    match node {
        JsonTemplateNode::IntSlot { expr, .. } => is_infallible_int_expr(expr, block),
        JsonTemplateNode::Object(entries) => entries
            .iter()
            .all(|(_, child)| all_int_slots_infallible(child, block)),
    }
}

fn non_target_int_slots_infallible(
    node: &JsonTemplateNode<'_>,
    path: &[&[u8]],
    block: &Block,
) -> bool {
    match (node, path) {
        (JsonTemplateNode::IntSlot { .. }, []) => true,
        (JsonTemplateNode::IntSlot { expr, .. }, _) => is_infallible_int_expr(expr, block),
        (JsonTemplateNode::Object(entries), [head, tail @ ..]) => {
            entries.iter().all(|(k, child)| {
                if k.as_slice() == *head {
                    non_target_int_slots_infallible(child, tail, block)
                } else {
                    all_int_slots_infallible(child, block)
                }
            })
        }
        (JsonTemplateNode::Object(entries), []) => entries
            .iter()
            .all(|(_, child)| all_int_slots_infallible(child, block)),
    }
}

fn is_infallible_int_expr(expr: &EvalExpr, block: &Block) -> bool {
    match expr {
        EvalExpr::Column(reg) => block
            .column(*reg)
            .is_ok_and(|col| !col.data_type().holds_null()),
        EvalExpr::Literal(v) => !v.is_null(),
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } => {
            if call.result_type().holds_null()
                || !matches!(
                    call.result_type(),
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                )
            {
                return false;
            }
            let op_ok = match op {
                ArithmeticOp::Plus
                | ArithmeticOp::Minus
                | ArithmeticOp::Multiply
                | ArithmeticOp::BitAnd
                | ArithmeticOp::BitOr
                | ArithmeticOp::BitXor => true,
                ArithmeticOp::Modulo => {
                    matches!(right.as_ref(), EvalExpr::Literal(Value::UInt64(n)) if *n != 0)
                        || matches!(right.as_ref(), EvalExpr::Literal(Value::Int64(n)) if *n > 0)
                }
                _ => false,
            };
            op_ok && is_infallible_int_expr(left, block) && is_infallible_int_expr(right, block)
        }
        _ => false,
    }
}

pub(super) fn constructed_json_extract_int(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some(path) = literal_json_path(path_args) else {
        return Ok(None);
    };
    if let EvalExpr::Case {
        operand: None,
        whens,
        else_expr: Some(otherwise),
        ..
    } = doc
        && let [arm] = whens.as_slice()
        && arm.cmp.is_none()
        && let Some(then_tpl) = parse_json_int_template(&arm.then)
        && let Some(else_tpl) = parse_json_int_template(otherwise)
        && non_target_int_slots_infallible(&then_tpl, &path, block)
        && non_target_int_slots_infallible(&else_tpl, &path, block)
    {
        let n = block.rows();
        let then_slot = match lookup_json_template(&then_tpl, &path) {
            Some(JsonTemplateNode::IntSlot { expr, ty }) => Some((*expr, ty)),
            _ => None,
        };
        let else_slot = match lookup_json_template(&else_tpl, &path) {
            Some(JsonTemplateNode::IntSlot { expr, ty }) => Some((*expr, ty)),
            _ => None,
        };
        let cond_mask = eval_cond_mask_bytes(&arm.when, block, ctx)?;
        if then_slot.is_none() && else_slot.is_none() {
            return Ok(Some(Column::constant(DataType::Int64, Value::Int64(0), n)));
        }
        let mut out = vec![0i64; n];
        let eval_branch = |slot: Option<(&EvalExpr, &DataType)>,
                           want_true: bool,
                           out: &mut [i64],
                           ctx: &mut dyn EvalContext|
         -> Result<bool> {
            let Some((expr, ty)) = slot else {
                return Ok(true);
            };
            if is_infallible_int_expr(expr, block) {
                let Some(col) = eval_int_slot_to_i64(expr, ty, block, ctx)? else {
                    return Ok(false);
                };
                if let Some((buf, sel)) = col.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::Int64(vals) = buf.view().values
                {
                    for (r, &m) in cond_mask.iter().enumerate() {
                        if (m != 0) == want_true {
                            out[r] = vals[sel.source_row(r)];
                        }
                    }
                } else {
                    for (r, &m) in cond_mask.iter().enumerate() {
                        if (m != 0) == want_true {
                            out[r] = col.as_i64(r).unwrap_or(0);
                        }
                    }
                }
                return Ok(true);
            }
            // Evaluate potentially fallible branch expressions only on the rows that take
            // that branch so CASE short-circuiting is preserved.
            let rows: Vec<u32> = cond_mask
                .iter()
                .enumerate()
                .filter_map(|(r, &m)| ((m != 0) == want_true).then_some(r as u32))
                .collect();
            if rows.is_empty() {
                return Ok(true);
            }
            let selected = block.selected(RowSelection::indices(rows.clone()))?;
            let Some(col) = eval_int_slot_to_i64(expr, ty, &selected, ctx)? else {
                return Ok(false);
            };
            for (pos, &row) in rows.iter().enumerate() {
                out[row as usize] = col.as_i64(pos).unwrap_or(0);
            }
            Ok(true)
        };
        if !eval_branch(then_slot, true, &mut out, ctx)?
            || !eval_branch(else_slot, false, &mut out, ctx)?
        {
            return Ok(None);
        }
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(out)))));
    }
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let Some(template) = parse_json_int_template(doc) else {
        return Ok(None);
    };
    if !non_target_int_slots_infallible(&template, &path, block) {
        return Ok(None);
    }
    let Some(target) = lookup_json_template(&template, &path) else {
        return Ok(Some(Column::constant(
            DataType::Int64,
            Value::Int64(0),
            block.rows(),
        )));
    };
    let JsonTemplateNode::IntSlot { expr, ty } = target else {
        return Ok(Some(Column::constant(
            DataType::Int64,
            Value::Int64(0),
            block.rows(),
        )));
    };
    eval_int_slot_to_i64(expr, ty, block, ctx)
}
fn static_json_has_path(expr: &EvalExpr, path: &[&[u8]], block: &Block) -> Option<bool> {
    let template = parse_json_int_template(expr)?;
    all_int_slots_infallible(&template, block)
        .then(|| lookup_json_template(&template, path).is_some())
}

pub(super) fn constructed_json_has_path(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some(path) = literal_json_path(path_args) else {
        return Ok(None);
    };
    if let Some(found) = static_json_has_path(doc, &path, block) {
        return Ok(Some(Column::constant(
            DataType::UInt8,
            Value::UInt64(u64::from(found)),
            block.rows(),
        )));
    }
    if let EvalExpr::Case {
        operand: None,
        whens,
        else_expr: Some(otherwise),
        ..
    } = doc
        && let [arm] = whens.as_slice()
        && arm.cmp.is_none()
        && let Some(then_has) = static_json_has_path(&arm.then, &path, block)
        && let Some(else_has) = static_json_has_path(otherwise, &path, block)
    {
        let n = block.rows();
        let cond_mask = eval_cond_mask_bytes(&arm.when, block, ctx)?;
        if then_has == else_has {
            return Ok(Some(Column::constant(
                DataType::UInt8,
                Value::UInt64(u64::from(then_has)),
                n,
            )));
        }
        let out = cond_mask
            .into_iter()
            .map(|m| u8::from(if m != 0 { then_has } else { else_has }))
            .collect();
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            &DataType::UInt8,
            out,
        )?))));
    }
    constructed_json_has_path_template(doc, path_args, block, ctx)
}

/* ============================================================================
 * Constructed JSON template truth-table evaluator (`json_length`, `json_has_path`,
 * `json_valid` over `concat(...)` with integer slots, plain-ASCII string slots,
 * and up to 3 conditional literal branches).
 * ============================================================================ */

const MAX_JSON_TEMPLATE_CONDS: usize = 3;

enum JsonTplPiece<'a> {
    Lit(&'a [u8]),
    Int {
        signed: bool,
    },
    PlainString(usize),
    Cond {
        cond_idx: usize,
        then_bytes: &'a [u8],
        else_bytes: &'a [u8],
    },
}

fn collect_json_tpl_pieces<'a>(
    expr: &'a EvalExpr,
    block: &Block,
    pieces: &mut Vec<JsonTplPiece<'a>>,
    conds: &mut Vec<&'a EvalExpr>,
) -> bool {
    match expr {
        EvalExpr::Literal(Value::String(bytes)) => {
            pieces.push(JsonTplPiece::Lit(bytes));
            true
        }
        EvalExpr::Concat { left, right } => {
            collect_json_tpl_pieces(left, block, pieces, conds)
                && collect_json_tpl_pieces(right, block, pieces, conds)
        }
        EvalExpr::Column(reg) => {
            let Ok(col) = block.column(*reg) else {
                return false;
            };
            if matches!(col.data_type(), DataType::String | DataType::FixedString(_)) {
                pieces.push(JsonTplPiece::PlainString(*reg));
                true
            } else {
                false
            }
        }
        EvalExpr::Func { kernel, args, .. } => match kernel.signature() {
            Some(("concat", _, _)) => args
                .iter()
                .all(|arg| collect_json_tpl_pieces(arg, block, pieces, conds)),
            Some(("to_string", [arg_ty], _))
                if args.len() == 1
                    && !arg_ty.holds_null()
                    && matches!(
                        arg_ty,
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                    )
                    && is_infallible_int_expr(&args[0], block) =>
            {
                let signed = matches!(
                    arg_ty,
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                );
                pieces.push(JsonTplPiece::Int { signed });
                true
            }
            Some(("if", _, _)) if args.len() == 3 => {
                let [
                    cond,
                    EvalExpr::Literal(Value::String(t)),
                    EvalExpr::Literal(Value::String(e)),
                ] = args.as_slice()
                else {
                    return false;
                };
                if conds.len() >= MAX_JSON_TEMPLATE_CONDS {
                    return false;
                }
                let cond_idx = conds.len();
                conds.push(cond);
                pieces.push(JsonTplPiece::Cond {
                    cond_idx,
                    then_bytes: t,
                    else_bytes: e,
                });
                true
            }
            _ => false,
        },
        EvalExpr::Case {
            operand: None,
            whens,
            else_expr: Some(otherwise),
            ..
        } => {
            let [arm] = whens.as_slice() else {
                return false;
            };
            if arm.cmp.is_some() {
                return false;
            }
            let (EvalExpr::Literal(Value::String(t)), EvalExpr::Literal(Value::String(e))) =
                (&arm.then, otherwise.as_ref())
            else {
                return false;
            };
            if conds.len() >= MAX_JSON_TEMPLATE_CONDS {
                return false;
            }
            let cond_idx = conds.len();
            conds.push(&arm.when);
            pieces.push(JsonTplPiece::Cond {
                cond_idx,
                then_bytes: t,
                else_bytes: e,
            });
            true
        }
        _ => false,
    }
}

fn plain_json_ascii(bytes: &[u8]) -> bool {
    bytes
        .iter()
        .all(|&b| (0x20..0x7f).contains(&b) && b != b'"' && b != b'\\')
}

/**
 * Verify that every `PlainString` column in `pieces` contains only plain JSON-safe ASCII bytes
 * across all rows of `block` (no quotes, backslashes, or control characters). Exact JSON value
 * position validation for both `PlainString` and `Int` slots is performed against each assembled
 * probe document by [`json_slots_are_value_invariant`].
 */
fn validate_json_string_slots(pieces: &[JsonTplPiece<'_>], block: &Block) -> Result<bool> {
    let mut checked_cols = Vec::new();
    for piece in pieces {
        let JsonTplPiece::PlainString(reg) = *piece else {
            continue;
        };
        if checked_cols.contains(&reg) {
            continue;
        }
        checked_cols.push(reg);
        let col = block.column(reg)?;
        if let Some(flags) =
            col.map_string_cycles(|_, bytes| Ok(u8::from(plain_json_ascii(bytes))))?
        {
            if flags.contains(&0) {
                return Ok(false);
            }
        } else {
            let read = col.string_reader();
            for row in 0..block.rows() {
                if !read(row).is_some_and(plain_json_ascii) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/**
 * Verify against a valid assembled JSON probe that every dynamic slot is structurally
 * invariant to its runtime value:
 * - A `PlainString` slot must sit strictly inside a JSON string **value** (not an object key
 *   and not immediately after an unescaped backslash).
 * - An `Int` slot must either sit strictly inside a JSON string **value** or occupy an entire
 *   standalone JSON number token.
 */
pub(super) fn json_slots_are_value_invariant(json: &[u8], slots: &[(usize, usize, bool)]) -> bool {
    let mut i = 0usize;
    let mut slot_idx = 0usize;
    while i < json.len() {
        let b = json[i];
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            if slot_idx < slots.len() && slots[slot_idx].0 < i + 1 {
                return false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            let str_start = i;
            i += 1;
            let mut str_end = i;
            let mut escape_hits_slot = false;
            while i < json.len() {
                if json[i] == b'\\' {
                    let esc_end = if json.get(i + 1) == Some(&b'u') {
                        (i + 6).min(json.len())
                    } else {
                        (i + 2).min(json.len())
                    };
                    if slots[slot_idx..]
                        .iter()
                        .take_while(|&&(s, _, _)| s < esc_end)
                        .any(|&(s, e, _)| s < esc_end && e > i + 1)
                    {
                        escape_hits_slot = true;
                    }
                    i = esc_end;
                    continue;
                }
                if json[i] == b'"' {
                    str_end = i;
                    i += 1;
                    break;
                }
                i += 1;
            }
            let mut j = i;
            while j < json.len() && matches!(json[j], b' ' | b'\t' | b'\r' | b'\n') {
                j += 1;
            }
            let is_key = json.get(j) == Some(&b':');
            while slot_idx < slots.len() && slots[slot_idx].0 < i {
                let (s, e, _) = slots[slot_idx];
                if is_key || escape_hits_slot || !(s > str_start && e <= str_end) {
                    return false;
                }
                slot_idx += 1;
            }
            continue;
        }
        if b == b'-' || b.is_ascii_digit() {
            let num_start = i;
            i += 1;
            while i < json.len()
                && matches!(json[i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                i += 1;
            }
            let num_end = i;
            while slot_idx < slots.len() && slots[slot_idx].0 < num_end {
                let (s, e, is_int) = slots[slot_idx];
                if !is_int || s != num_start || e != num_end {
                    return false;
                }
                slot_idx += 1;
            }
            continue;
        }
        if slot_idx < slots.len() && slots[slot_idx].0 < i + 1 {
            return false;
        }
        i += 1;
    }
    slot_idx == slots.len()
}

fn assemble_json_probe(
    pieces: &[JsonTplPiece<'_>],
    mask: usize,
    alt_probe: bool,
    out: &mut Vec<u8>,
    slots: &mut Vec<(usize, usize, bool)>,
) {
    out.clear();
    slots.clear();
    for piece in pieces {
        match *piece {
            JsonTplPiece::Lit(bytes) => out.extend_from_slice(bytes),
            JsonTplPiece::Int { signed } => {
                let start = out.len();
                if !alt_probe {
                    out.push(b'0');
                } else if signed {
                    out.extend_from_slice(b"-1");
                } else {
                    out.extend_from_slice(b"42");
                }
                slots.push((start, out.len(), true));
            }
            JsonTplPiece::PlainString(_) => {
                let start = out.len();
                if !alt_probe {
                    out.push(b'x');
                } else {
                    out.extend_from_slice(b"yz");
                }
                slots.push((start, out.len(), false));
            }
            JsonTplPiece::Cond {
                cond_idx,
                then_bytes,
                else_bytes,
            } => {
                let taken = ((mask >> cond_idx) & 1) != 0;
                out.extend_from_slice(if taken { then_bytes } else { else_bytes });
            }
        }
    }
}

fn select_json_node_path(input: &[u8], path: &[Value]) -> Option<coordinator_types::JsonNode> {
    let mut node = coordinator_types::parse_json(input).ok()?;
    for part in path {
        node = match (node, part) {
            (coordinator_types::JsonNode::Object(entries), Value::String(key)) => entries
                .into_iter()
                .find(|(candidate, _)| candidate.as_bytes() == key.as_ref())
                .map(|(_, child)| child)?,
            (coordinator_types::JsonNode::Object(entries), index) => {
                let pos = json_path_index(index, entries.len())?;
                entries.into_iter().nth(pos)?.1
            }
            (coordinator_types::JsonNode::Array(items), index) => {
                let pos = json_path_index(index, items.len())?;
                items.into_iter().nth(pos)?
            }
            _ => return None,
        };
    }
    Some(node)
}

fn json_path_index(value: &Value, len: usize) -> Option<usize> {
    let index = value.as_i256()?.to_i128()?;
    let pos = if index > 0 {
        index - 1
    } else {
        (len as i128).checked_add(index)?
    };
    (pos >= 0 && pos < len as i128).then_some(pos as usize)
}

fn eval_cond_mask_bytes(
    cond: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Vec<u8>> {
    let n = block.rows();
    let col = eval_block_auto(cond, block, ctx)?;
    if let Some((buf, sel)) = col.buffer()
        && buf.view().nulls.is_none()
        && let ColumnView::UInt8(vals) = buf.view().values
    {
        if let Some(dense) = sel.contiguous(vals) {
            return Ok(dense.iter().map(|&v| u8::from(v != 0)).collect());
        }
        return Ok((0..n)
            .map(|r| u8::from(vals[sel.source_row(r)] != 0))
            .collect());
    }
    Ok((0..n)
        .map(|r| u8::from(col.truth(r) == Some(true)))
        .collect())
}

fn eval_json_tpl_u64(
    conds: &[&EvalExpr],
    table: &[u64; 8],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let n = block.rows();
    let combos = 1usize << conds.len();
    if table[..combos].iter().all(|&v| v == table[0]) {
        if n > 0 {
            for &cond in conds {
                let _ = eval_cond_mask_bytes(cond, block, ctx)?;
            }
        }
        return Ok(Column::constant(
            DataType::UInt64,
            Value::UInt64(table[0]),
            n,
        ));
    }
    let out: Vec<u64> = match conds.len() {
        1 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let (v0, v1) = (table[0], table[1]);
            m0.iter().map(|&b| if b != 0 { v1 } else { v0 }).collect()
        }
        2 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            m0.iter()
                .zip(&m1)
                .map(|(&a, &b)| table[usize::from(a) | (usize::from(b) << 1)])
                .collect()
        }
        3 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            let m2 = eval_cond_mask_bytes(conds[2], block, ctx)?;
            (0..n)
                .map(|i| {
                    table
                        [usize::from(m0[i]) | (usize::from(m1[i]) << 1) | (usize::from(m2[i]) << 2)]
                })
                .collect()
        }
        _ => unreachable!("bounded by MAX_JSON_TEMPLATE_CONDS"),
    };
    Ok(Column::new(Arc::new(ColumnBuffer::from_u64(out))))
}

fn eval_json_tpl_u8(
    conds: &[&EvalExpr],
    table: &[u8; 8],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let n = block.rows();
    let combos = 1usize << conds.len();
    if table[..combos].iter().all(|&v| v == table[0]) {
        if n > 0 {
            for &cond in conds {
                let _ = eval_cond_mask_bytes(cond, block, ctx)?;
            }
        }
        return Ok(Column::constant(
            DataType::UInt8,
            Value::UInt64(u64::from(table[0])),
            n,
        ));
    }
    let out: Vec<u8> = match conds.len() {
        1 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let (v0, v1) = (table[0], table[1]);
            m0.iter().map(|&b| if b != 0 { v1 } else { v0 }).collect()
        }
        2 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            m0.iter()
                .zip(&m1)
                .map(|(&a, &b)| table[usize::from(a) | (usize::from(b) << 1)])
                .collect()
        }
        3 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            let m2 = eval_cond_mask_bytes(conds[2], block, ctx)?;
            (0..n)
                .map(|i| {
                    table
                        [usize::from(m0[i]) | (usize::from(m1[i]) << 1) | (usize::from(m2[i]) << 2)]
                })
                .collect()
        }
        _ => unreachable!("bounded by MAX_JSON_TEMPLATE_CONDS"),
    };
    Ok(Column::new(Arc::new(ColumnBuffer::from_u8(
        &DataType::UInt8,
        out,
    )?)))
}

/**
 * Evaluate `json_length(concat(...)[, path...])` directly via a pre-validated truth table
 * over conditional literal branches, avoiding string materialization and per-row JSON parsing.
 */
pub(super) fn constructed_json_length(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let mut path = Vec::with_capacity(path_args.len());
    for arg in path_args {
        let EvalExpr::Literal(v) = arg else {
            return Ok(None);
        };
        if v.is_null() {
            return Ok(None);
        }
        path.push(v.clone());
    }
    let mut pieces = Vec::new();
    let mut conds = Vec::new();
    if !collect_json_tpl_pieces(doc, block, &mut pieces, &mut conds) || pieces.is_empty() {
        return Ok(None);
    }
    if !validate_json_string_slots(&pieces, block)? {
        return Ok(None);
    }
    let combos = 1usize << conds.len();
    let mut table = [0u64; 8];
    let mut buf_a = Vec::with_capacity(128);
    let mut buf_b = Vec::with_capacity(128);
    let mut slots_a = Vec::new();
    let mut slots_b = Vec::new();
    for (mask, slot) in table.iter_mut().enumerate().take(combos) {
        assemble_json_probe(&pieces, mask, false, &mut buf_a, &mut slots_a);
        assemble_json_probe(&pieces, mask, true, &mut buf_b, &mut slots_b);
        if !coordinator_types::json_valid(&buf_a)
            || !coordinator_types::json_valid(&buf_b)
            || !json_slots_are_value_invariant(&buf_a, &slots_a)
            || !json_slots_are_value_invariant(&buf_b, &slots_b)
        {
            return Ok(None);
        }
        let len_a = if path.is_empty() {
            coordinator_types::json_container_length(&buf_a)
        } else {
            match select_json_node_path(&buf_a, &path) {
                Some(coordinator_types::JsonNode::Array(items)) => items.len() as u64,
                Some(coordinator_types::JsonNode::Object(entries)) => entries.len() as u64,
                _ => 0,
            }
        };
        let len_b = if path.is_empty() {
            coordinator_types::json_container_length(&buf_b)
        } else {
            match select_json_node_path(&buf_b, &path) {
                Some(coordinator_types::JsonNode::Array(items)) => items.len() as u64,
                Some(coordinator_types::JsonNode::Object(entries)) => entries.len() as u64,
                _ => 0,
            }
        };
        if len_a != len_b {
            return Ok(None);
        }
        *slot = len_a;
    }
    Ok(Some(eval_json_tpl_u64(&conds, &table, block, ctx)?))
}

fn constructed_json_has_path_template(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let mut path = Vec::with_capacity(path_args.len());
    for arg in path_args {
        let EvalExpr::Literal(v) = arg else {
            return Ok(None);
        };
        if v.is_null() {
            return Ok(None);
        }
        path.push(v.clone());
    }
    let mut pieces = Vec::new();
    let mut conds = Vec::new();
    if !collect_json_tpl_pieces(doc, block, &mut pieces, &mut conds) || pieces.is_empty() {
        return Ok(None);
    }
    if !validate_json_string_slots(&pieces, block)? {
        return Ok(None);
    }
    let combos = 1usize << conds.len();
    let mut table = [0u8; 8];
    let mut buf_a = Vec::with_capacity(128);
    let mut buf_b = Vec::with_capacity(128);
    let mut slots_a = Vec::new();
    let mut slots_b = Vec::new();
    for (mask, slot) in table.iter_mut().enumerate().take(combos) {
        assemble_json_probe(&pieces, mask, false, &mut buf_a, &mut slots_a);
        assemble_json_probe(&pieces, mask, true, &mut buf_b, &mut slots_b);
        if !coordinator_types::json_valid(&buf_a)
            || !coordinator_types::json_valid(&buf_b)
            || !json_slots_are_value_invariant(&buf_a, &slots_a)
            || !json_slots_are_value_invariant(&buf_b, &slots_b)
        {
            return Ok(None);
        }
        let has_a = u8::from(select_json_node_path(&buf_a, &path).is_some());
        let has_b = u8::from(select_json_node_path(&buf_b, &path).is_some());
        if has_a != has_b {
            return Ok(None);
        }
        *slot = has_a;
    }
    Ok(Some(eval_json_tpl_u8(&conds, &table, block, ctx)?))
}

pub(super) fn constructed_json_valid(
    doc: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let mut pieces = Vec::new();
    let mut conds = Vec::new();
    if !collect_json_tpl_pieces(doc, block, &mut pieces, &mut conds) || pieces.is_empty() {
        return Ok(None);
    }
    if !validate_json_string_slots(&pieces, block)? {
        return Ok(None);
    }
    let combos = 1usize << conds.len();
    let mut table = [0u8; 8];
    let mut buf_a = Vec::with_capacity(128);
    let mut buf_b = Vec::with_capacity(128);
    let mut slots_a = Vec::new();
    let mut slots_b = Vec::new();
    for (mask, slot) in table.iter_mut().enumerate().take(combos) {
        assemble_json_probe(&pieces, mask, false, &mut buf_a, &mut slots_a);
        assemble_json_probe(&pieces, mask, true, &mut buf_b, &mut slots_b);
        let va = u8::from(coordinator_types::json_valid(&buf_a));
        let vb = u8::from(coordinator_types::json_valid(&buf_b));
        if va != vb {
            return Ok(None);
        }
        if !slots_a.is_empty()
            && (va == 0
                || !json_slots_are_value_invariant(&buf_a, &slots_a)
                || !json_slots_are_value_invariant(&buf_b, &slots_b))
        {
            return Ok(None);
        }
        *slot = va;
    }
    Ok(Some(eval_json_tpl_u8(&conds, &table, block, ctx)?))
}
