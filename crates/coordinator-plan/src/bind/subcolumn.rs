/*!
 * Dotted names after a value: subcolumns of a column (`n.null`, `a.size0`, `m.keys`,
 * `t.x`, `v.UInt8`, `d.Int64`, the JSON paths `j.a.b`, `j.a.:Int64`, `j.^a`) and the
 * elements of an expression's value (`(1, 2).1`).
 *
 * The parser cannot tell `t.x` (column `x` of table `t`) from `t.x` (element `x` of
 * column `t`), so the binder decides by what the scope holds, in the engine's order:
 * a dotted name that begins with names is read as `column.subcolumn...`, then as
 * `table.column.subcolumn...`, then, after a schema, as
 * `schema.table.column.subcolumn...`; the first reading whose column has the rest of
 * the name as a subcolumn (or is the whole name) answers. Within each, a column whose
 * own name has dots comes first, the longest first: `n.a.size0` is `size0` of the
 * column `n.a` before it is the subcolumn `a.size0` of `n`. A column of a table named
 * like one of the table's columns is therefore read as that column's subcolumn when
 * it has one. The column is bound as a plain column reference, so a
 * group key, a NATURAL/USING column, and a correlated reference work under a subcolumn
 * as they do alone. A name that reads as no column but names the `Array` columns of a
 * `Nested` structure (`n` of `n.a` and `n.b`, see [`bind_nested_group`]) is that
 * structure.
 *
 * After any other expression a step is the engine's `tuple_element`, except on a `JSON`
 * value, where the rest of the name is a path.
 */

use std::borrow::Cow;
use std::sync::Arc;

use coordinator_expr::EvalExpr;
use coordinator_functions::FunctionRegistry;
use coordinator_sql::{ElementStep, Expr};
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, Result, Subcolumn, SubcolumnPart, Value,
    split_nested_name,
};

use crate::bind::expr::{bind_typed, bind_typed_plain, call_function};
use crate::bind::scope::Scope;
use crate::bind::typed::Bound;
use crate::plan_ctx::PlanCtx;

/** One part of a dotted name, with the type after `.:` parsed. */
enum Part<'e> {
    /** A name: a table, a column, a subcolumn, a tuple element, or a JSON path part. */
    Name(&'e str),
    /** `.N`. */
    Index(u64),
    /** `.:T`, with `T` as written. */
    Typed(DataType, &'e str),
    /** `.^name`. */
    SubObject(&'e str),
}

impl<'e> Part<'e> {
    /** The part as a subcolumn step. */
    fn as_sub(&self) -> SubcolumnPart<'_> {
        match self {
            Part::Name(n) => SubcolumnPart::Name(n),
            Part::Index(n) => SubcolumnPart::Index(*n),
            Part::Typed(t, _) => SubcolumnPart::Typed(t),
            Part::SubObject(n) => SubcolumnPart::SubObject(n),
        }
    }

    /** The name, when the part is one. */
    fn name(&self) -> Option<&'e str> {
        match self {
            Part::Name(n) => Some(n),
            _ => None,
        }
    }
}

/** The dotted name `parts` as written, for messages: `t.a.:Int64`, `j.^a`. */
fn dotted_text(parts: &[Part<'_>]) -> String {
    let mut out = String::new();
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            out.push('.');
        }
        match part {
            Part::Name(n) => out.push_str(n),
            Part::Index(n) => out.push_str(&n.to_string()),
            Part::Typed(_, t) => {
                out.push(':');
                out.push_str(t);
            }
            Part::SubObject(n) => {
                out.push('^');
                out.push_str(n);
            }
        }
    }
    out
}

/**
 * A dotted name split into its parts: the expression it begins with, the parts, and
 * how many of the parts name the column reference it begins with (none when it begins
 * with another expression).
 */
struct Dotted<'e> {
    root: &'e Expr,
    parts: Vec<Part<'e>>,
    names: usize,
}

/** One reading of a dotted name. */
struct Reading<'e> {
    /** The table the column is read in, when the reading begins with one. */
    table: Option<&'e str>,
    /** The column, one part or several joined by dots. */
    column: Cow<'e, str>,
    /** Where the subcolumn begins in the parts. */
    rest: usize,
    /** Whether the reading is the column reference the name is written as. */
    own: bool,
}

/** What a dotted name that begins with names reads as. */
enum Resolution<'e> {
    /**
     * The column `table.column`, whose type `ty` has the subcolumn that begins at part
     * `rest`; the column itself when that is the end of the parts.
     */
    Subcolumn {
        table: Option<&'e str>,
        column: Cow<'e, str>,
        rest: usize,
        ty: DataType,
    },
    /** The column reference the name itself is, with no subcolumn. */
    Plain,
    /** The `Nested` structure `group` of the table `table`. */
    Nested { table: &'e str, group: &'e str },
    /** No reading resolves; the error to report. */
    Unresolved(Error),
}

impl<'e> Dotted<'e> {
    /**
     * Split `e` when it is a dotted name: a qualified column reference, or a chain of
     * steps after a dot. The type after `.:` is parsed and, with a `registry`, checked
     * as a cast's target is. `None` for any other expression.
     *
     * # Errors
     *
     * `UNKNOWN_TYPE`, `INVALID_TYPE_DEFINITION`, or a refused aggregate state type
     * after `.:`.
     */
    fn split(e: &'e Expr, registry: Option<&FunctionRegistry>) -> Result<Option<Dotted<'e>>> {
        if !matches!(
            e,
            Expr::Column { table: Some(_), .. } | Expr::Element { .. }
        ) {
            return Ok(None);
        }
        let mut steps = Vec::new();
        let mut root = e;
        while let Expr::Element { expr, step } = root {
            steps.push(step);
            root = expr;
        }
        steps.reverse();
        let mut parts = Vec::with_capacity(steps.len() + 3);
        if let Expr::Column {
            schema,
            table,
            name,
            ..
        } = root
        {
            parts.extend(schema.iter().chain(table).map(|n| Part::Name(n)));
            parts.push(Part::Name(name));
        }
        let names = parts.len();
        for step in steps {
            parts.push(match step {
                ElementStep::Name(n) => Part::Name(n),
                ElementStep::Index(n) => Part::Index(*n),
                ElementStep::Typed(t) => {
                    let ty = DataType::from_name(t)?;
                    if let Some(registry) = registry {
                        registry.check_state_type(&ty)?;
                    }
                    Part::Typed(ty, t)
                }
                ElementStep::SubObject(n) => Part::SubObject(n),
            });
        }
        Ok(Some(Dotted { root, parts, names }))
    }

    /**
     * The readings of a name that begins with names, in the order they are tried:
     * `column.rest`, `table.column.rest`, and after a schema `schema.table.column.rest`
     * (the schema itself is not checked, as for any column reference). Each column is
     * first read as several of the names joined by dots, the most first, then as one.
     */
    fn readings(&self) -> Vec<Reading<'e>> {
        let leading = self
            .parts
            .iter()
            .take_while(|p| matches!(p, Part::Name(_)))
            .count();
        let mut readings = Vec::new();
        let mut from = |table: Option<&'e str>, start: usize| {
            for end in (start + 2..=leading).rev() {
                let names: Vec<&str> = self.parts[start..end]
                    .iter()
                    .filter_map(Part::name)
                    .collect();
                readings.push(Reading {
                    table,
                    column: Cow::Owned(names.join(".")),
                    rest: end,
                    own: false,
                });
            }
            if let Some(column) = self.parts.get(start).and_then(Part::name) {
                readings.push(Reading {
                    table,
                    column: Cow::Borrowed(column),
                    rest: start + 1,
                    own: start + 1 == self.names,
                });
            }
        };
        from(None, 0);
        if leading >= 2 {
            from(self.parts[0].name(), 1);
        }
        if self.names == 3 && leading >= 3 {
            from(self.parts[1].name(), 2);
        }
        readings
    }

    /**
     * What the name reads as in `scope`: the first reading whose column has the rest
     * of the name as a subcolumn, or is the whole name. The readings are only probed
     * ([`Scope::probe_column_type`]), so a column a reading does not use leaves no
     * trace; the caller binds the reading that answers. A reading as an unqualified
     * column that is not the reference's own is no reading when it is ambiguous.
     *
     * # Errors
     *
     * An ambiguity or another failure of a qualified reading's resolution, or of the
     * reference's own, other than a missing table or column.
     */
    fn resolve(&self, scope: &Scope) -> Result<Resolution<'e>> {
        let mut found_column = false;
        let mut own_error = None;
        let mut first_error = None;
        let readings = self.readings();
        for Reading {
            table,
            column,
            rest,
            own,
        } in &readings
        {
            let (table, rest, own) = (*table, *rest, *own);
            let tail = &self.parts[rest..];
            let ty = match scope.probe_column_type(table, column) {
                Ok(Some(ty)) => ty,
                Ok(None) => {
                    if own {
                        own_error = Some(Error::new(
                            ErrorCode::UnknownColumn,
                            format!("Unknown column {column}"),
                        ));
                    }
                    continue;
                }
                Err(_) if table.is_none() && !own => continue,
                Err(e) if is_not_found(&e) => {
                    if own {
                        own_error = Some(e);
                    } else {
                        first_error.get_or_insert(e);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            if tail.is_empty() && own {
                return Ok(Resolution::Plain);
            }
            if tail.is_empty() || has_subcolumn(&ty, tail) {
                return Ok(Resolution::Subcolumn {
                    table,
                    column: column.clone(),
                    rest,
                    ty,
                });
            }
            found_column = true;
        }
        // A table's name and then one more: a `Nested` structure of that table, when its
        // columns are there.
        if !found_column {
            for Reading {
                table,
                column,
                rest,
                ..
            } in &readings
            {
                if let (Some(table), Cow::Borrowed(group)) = (*table, column)
                    && *rest == self.parts.len()
                    && !scope.nested_members(Some(table), group).is_empty()
                {
                    return Ok(Resolution::Nested { table, group });
                }
            }
        }
        Ok(Resolution::Unresolved(match own_error.or(first_error) {
            Some(e) if !found_column => e,
            _ => Error::new(
                ErrorCode::UnknownColumn,
                format!("Unknown column {}", dotted_text(&self.parts)),
            ),
        }))
    }
}

/** Whether `e` reports a reference to no table or no column, which a subcolumn may explain. */
fn is_not_found(e: &Error) -> bool {
    matches!(
        e.error_code(),
        ErrorCode::UnknownColumn | ErrorCode::UnknownTable
    )
}

/**
 * Bind `e` when it is a dotted name that reads as a column with a subcolumn (see the
 * module docs), or report the error of a dotted name that reads as nothing. `None` for
 * any other expression, and for a column reference without a subcolumn, which the
 * caller binds as such.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` `Unknown column n.zz` - a column the name begins with has no such
 *   subcolumn.
 * * The reference's own error (`Unknown table zz`) when no column answers, and an
 *   ambiguity.
 * * `UNKNOWN_TYPE`, `INVALID_TYPE_DEFINITION` - the type after `.:`.
 * * The errors of binding the column and of `tuple_element` over a `QBit`.
 *
 * # Examples
 *
 * ```ignore
 * // Over `t(n Nullable(UInt8))`: `n.null` is a subcolumn, `t.n` a plain reference.
 * assert_eq!(bind_subcolumn(&scope, ctx, &expr_of("n.null"))?.unwrap().ty, DataType::UInt8);
 * assert!(bind_subcolumn(&scope, ctx, &expr_of("t.n"))?.is_none());
 * ```
 */
pub(crate) fn bind_subcolumn(scope: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<Option<Bound>> {
    let Some(dotted) = Dotted::split(e, Some(ctx.registry))? else {
        return Ok(None);
    };
    if dotted.names == 0 {
        return Ok(None);
    }
    match dotted.resolve(scope)? {
        Resolution::Plain => Ok(None),
        Resolution::Unresolved(err) => {
            if let Expr::Column {
                schema: None,
                table: Some(table),
                name,
            } = e
                && let Some(bound) = ctx.resolve_bare_param(Some(table), name)
            {
                return Ok(Some(bound));
            }
            Err(err)
        }
        Resolution::Nested { table, group } => bind_nested_group(scope, ctx, Some(table), group),
        Resolution::Subcolumn {
            table,
            column,
            rest,
            ty,
        } => {
            let reference = Expr::Column {
                schema: None,
                table: table.map(str::to_string),
                name: column.into_owned(),
            };
            let column = bind_typed_plain(scope, ctx, &reference)?;
            let rest = &dotted.parts[rest..];
            if rest.is_empty() {
                return Ok(Some(column));
            }
            let sub_parts: Vec<SubcolumnPart<'_>> = rest.iter().map(Part::as_sub).collect();
            match Subcolumn::resolve(&ty, &sub_parts) {
                Some(sub) => Ok(Some(extract(column, sub))),
                None => apply_steps(scope, ctx, column, rest).map(Some),
            }
        }
    }
}

/**
 * The `Nested` structure `group` of the source exposed as `table` (of any source when
 * `None`), read as the engine reads a name that is no column but the part before the
 * first dot of `Array` columns ([`Scope::nested_members`]): `nested(elements,
 * columns...)`, the array of the tuples of the columns' elements, so `n` of `n.a
 * Array(UInt8)` and `n.b Array(String)` is an `Array(Tuple(a UInt8, b String))`. `None`
 * when Unknown column is visible.
 *
 * # Errors
 *
 * The errors of binding the columns (`AMBIGUOUS_COLUMN` when two sources have one), and
 * of `nested`.
 */
pub(crate) fn bind_nested_group(
    scope: &Scope,
    ctx: &mut PlanCtx,
    table: Option<&str>,
    group: &str,
) -> Result<Option<Bound>> {
    let members = scope.nested_members(table, group);
    if members.is_empty() {
        return Ok(None);
    }
    let elements = members
        .iter()
        .map(|m| Value::string(split_nested_name(m).map_or(m.as_str(), |(_, e)| e)))
        .collect();
    let mut args = vec![Bound::known(
        Value::Array(elements),
        DataType::array(DataType::String),
    )];
    for member in &members {
        let reference = Expr::Column {
            schema: None,
            table: table.map(str::to_string),
            name: member.clone(),
        };
        args.push(bind_typed_plain(scope, ctx, &reference)?);
    }
    call_function(scope, ctx, "nested", args, Collation::Binary).map(Some)
}

/**
 * `e`, a chain of steps after a dot (`Expr::Element`) that does not begin with a
 * column's name: the steps applied to the expression it begins with (see the module
 * docs). A chain that begins with names is bound by [`bind_subcolumn`] first.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - `.:T` or `.^name` after a value that is not `JSON`, or
 *   a JSON path that a `JSON` value has not (`.:T` at a path declared with another type).
 * * `UNKNOWN_TYPE`, `INVALID_TYPE_DEFINITION` - the type after `.:`.
 * * The errors of `tuple_element` and of the expression the chain begins with.
 */
pub(crate) fn bind_element_chain(scope: &Scope, ctx: &mut PlanCtx, e: &Expr) -> Result<Bound> {
    let dotted = Dotted::split(e, Some(ctx.registry))?.expect("an element chain is a dotted name");
    let value = bind_typed(scope, ctx, dotted.root)?;
    apply_steps(scope, ctx, value, &dotted.parts[dotted.names..])
}

/**
 * The output name of `e` when it is a column with a subcolumn in `scope`: the column
 * and the subcolumn without the table (`n.null` for `t.n.null`,
 * ``j.a.:`Int64` ``, ``j.^`a` ``). `None` for any other expression, a column reference
 * without a subcolumn, and a name that does not resolve, which binding reports.
 */
pub(crate) fn subcolumn_name(scope: &Scope, e: &Expr) -> Option<String> {
    let dotted = Dotted::split(e, None).ok()??;
    if dotted.names == 0 {
        return None;
    }
    let Ok(Resolution::Subcolumn { column, rest, .. }) = dotted.resolve(scope) else {
        return None;
    };
    let mut name = column.to_string();
    for part in &dotted.parts[rest..] {
        match part {
            Part::Name(n) => name.push_str(&format!(".{n}")),
            Part::Index(n) => name.push_str(&format!(".{n}")),
            Part::Typed(t, _) => name.push_str(&format!(".:`{t}`")),
            Part::SubObject(n) => name.push_str(&format!(".^`{n}`")),
        }
    }
    Some(name)
}

/**
 * Whether a column of type `ty` has the subcolumn `rest`: a [`Subcolumn`], or the bit
 * planes of a `QBit` by number (`v.1`).
 */
fn has_subcolumn(ty: &DataType, rest: &[Part<'_>]) -> bool {
    let sub_parts: Vec<SubcolumnPart<'_>> = rest.iter().map(Part::as_sub).collect();
    Subcolumn::resolve(ty, &sub_parts).is_some()
        || (holds(ty, &|t| matches!(t, DataType::QBit(_)))
            && rest.iter().all(|p| matches!(p, Part::Index(_))))
}

/**
 * Resolve the steps `parts` after `value`. A name or position selects a tuple element,
 * a JSON path or its sub-object, or an element of the value held by `Dynamic`.
 * Once the value is `JSON` (or an array of it), `.:T` and `.^name` select its
 * subcolumns using the same rules as column expressions.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for `.:T` or `.^name` after a value that is not `JSON`, or
 * a JSON path the value's type does not have; the errors of `tuple_element`.
 */
fn apply_steps(
    scope: &Scope,
    ctx: &mut PlanCtx,
    mut value: Bound,
    parts: &[Part<'_>],
) -> Result<Bound> {
    for (i, part) in parts.iter().enumerate() {
        let typed_step = |p: &Part<'_>| matches!(p, Part::Typed(..) | Part::SubObject(_));
        if holds(&value.ty, &|t| matches!(t, DataType::Json(_)))
            && parts[i..].iter().any(typed_step)
        {
            let sub_parts: Vec<SubcolumnPart<'_>> = parts[i..].iter().map(Part::as_sub).collect();
            return match Subcolumn::resolve(&value.ty, &sub_parts) {
                Some(sub) => Ok(extract(value, sub)),
                None => Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    format!(
                        "type {} has no subcolumn {}",
                        value.ty,
                        dotted_text(&parts[i..])
                    ),
                )),
            };
        }
        let key = match part {
            Part::Name(n) => Bound::known(Value::string(n), DataType::String),
            Part::Index(n) => Bound::known(Value::UInt64(*n), DataType::UInt64),
            Part::Typed(..) | Part::SubObject(_) => {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    format!(
                        "the JSON path step {} needs a JSON value, got {}",
                        dotted_text(std::slice::from_ref(part)),
                        value.ty
                    ),
                ));
            }
        };
        value = call_function(
            scope,
            ctx,
            "tuple_element",
            vec![value, key],
            Collation::Binary,
        )?;
    }
    Ok(value)
}

/** Whether `ty`, or the element type of the arrays and the `Nullable` around it, passes `test`. */
fn holds(ty: &DataType, test: &dyn Fn(&DataType) -> bool) -> bool {
    match ty {
        DataType::Array(inner) | DataType::Nullable(inner) => holds(inner, test),
        t => test(t),
    }
}

/** The subcolumn `sub` of `value`: read now from a known value, else when evaluated. */
fn extract(value: Bound, sub: Subcolumn) -> Bound {
    let ty = sub.data_type().clone();
    if let Some(known) = value.value {
        return Bound::known(sub.extract(known), ty);
    }
    let expr = EvalExpr::Subcolumn {
        sub: Arc::new(sub),
        operand: Box::new(value.expr),
    };
    Bound::with_constness(expr, ty, value.constant)
}
