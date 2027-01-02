/*!
 * The canonical name of a type, as `toTypeName` and `system.column_catalog` print it.
 *
 * The name is the engine's: aliases resolve to their family (`INTEGER` prints as
 * `Int32`), parameters print in a fixed form (`Decimal(9, 2)`, `DateTime64(3, 'UTC')`),
 * defaults are left out (`Dynamic`, not `Dynamic(max_types=32)`), and names that are
 * not plain identifiers are back-quoted (`` Tuple(`a b` Int8) ``). Parsing a canonical
 * name gives back the same type.
 */

use std::fmt;

use super::{
    AggregateParam, AggregateSignature, DEFAULT_DYNAMIC_PATHS, DEFAULT_DYNAMIC_TYPES, DataType,
    JsonDef, TupleDef,
};

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::Decimal { precision, scale } => write!(f, "Decimal({precision}, {scale})"),
            DataType::FixedString(n) => write!(f, "FixedString({n})"),
            DataType::DateTime(None) => f.write_str("DateTime"),
            DataType::DateTime(Some(tz)) => {
                f.write_str("DateTime(")?;
                write_quoted(f, tz.name())?;
                f.write_str(")")
            }
            DataType::DateTime64(p, None) => write!(f, "DateTime64({p})"),
            DataType::DateTime64(p, Some(tz)) => {
                write!(f, "DateTime64({p}, ")?;
                write_quoted(f, tz.name())?;
                f.write_str(")")
            }
            DataType::Time64(p) => write!(f, "Time64({p})"),
            DataType::Enum8(def) | DataType::Enum16(def) => {
                f.write_str(self.family_name())?;
                f.write_str("(")?;
                for (i, (name, value)) in def.items().iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write_quoted(f, name)?;
                    write!(f, " = {value}")?;
                }
                f.write_str(")")
            }
            DataType::Interval(kind) => write!(f, "Interval{}", kind.name()),
            DataType::Nullable(_) | DataType::LowCardinality(_) | DataType::Array(_) => {
                // Peel consecutive single-child wrappers iteratively so deeply nested
                // inferred array types (up to `MAX_TYPE_DEPTH`) do not recurse once per
                // layer through `fmt::write`.
                let mut depth = 0usize;
                let mut current = self;
                while let DataType::Nullable(inner)
                | DataType::LowCardinality(inner)
                | DataType::Array(inner) = current
                {
                    f.write_str(current.family_name())?;
                    f.write_str("(")?;
                    depth += 1;
                    current = inner;
                }
                fmt::Display::fmt(current, f)?;
                for _ in 0..depth {
                    f.write_str(")")?;
                }
                Ok(())
            }
            DataType::Tuple(def) | DataType::Nested(def) => {
                f.write_str(self.family_name())?;
                write_elements(f, def)
            }
            DataType::Map(def) => write!(f, "Map({}, {})", def.key, def.value),
            DataType::Variant(def) => {
                f.write_str("Variant(")?;
                for (i, m) in def.members.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{m}")?;
                }
                f.write_str(")")
            }
            DataType::Dynamic { max_types } if *max_types == DEFAULT_DYNAMIC_TYPES => {
                f.write_str("Dynamic")
            }
            DataType::Dynamic { max_types } => write!(f, "Dynamic(max_types={max_types})"),
            DataType::Json(def) => write_json(f, def),
            DataType::AggregateFunction(sig) | DataType::SimpleAggregateFunction(sig) => {
                f.write_str(self.family_name())?;
                write_signature(f, sig)
            }
            DataType::QBit(def) if def.stride == def.dimension => {
                write!(f, "QBit({}, {})", def.element, def.dimension)
            }
            DataType::QBit(def) => write!(
                f,
                "QBit({}, {}, {})",
                def.element, def.dimension, def.stride
            ),
            other => f.write_str(other.family_name()),
        }
    }
}

/** `(T, ...)` or `(name T, ...)`; `()` for an empty tuple. */
fn write_elements(f: &mut fmt::Formatter<'_>, def: &TupleDef) -> fmt::Result {
    f.write_str("(")?;
    for (i, t) in def.elements.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        if let Some(names) = &def.names {
            write_identifier(f, &names[i])?;
            f.write_str(" ")?;
        }
        write!(f, "{t}")?;
    }
    f.write_str(")")
}

fn write_json(f: &mut fmt::Formatter<'_>, def: &JsonDef) -> fmt::Result {
    let mut parts: Vec<String> = Vec::new();
    if def.max_dynamic_types != DEFAULT_DYNAMIC_TYPES {
        parts.push(format!("max_dynamic_types={}", def.max_dynamic_types));
    }
    if def.max_dynamic_paths != DEFAULT_DYNAMIC_PATHS {
        parts.push(format!("max_dynamic_paths={}", def.max_dynamic_paths));
    }
    for (path, t) in def.typed_paths.iter() {
        parts.push(format!("{} {t}", json_path(path, "skip")));
    }
    for path in def.skip_paths.iter() {
        parts.push(format!("SKIP {}", json_path(path, "regexp")));
    }
    for re in def.skip_regexps.iter() {
        parts.push(format!("SKIP REGEXP {}", quoted(re.as_str())));
    }
    if parts.is_empty() {
        return f.write_str("JSON");
    }
    write!(f, "JSON({})", parts.join(", "))
}

/** `([version, ]function[(params)][, arg, ...])`. */
fn write_signature(f: &mut fmt::Formatter<'_>, sig: &AggregateSignature) -> fmt::Result {
    f.write_str("(")?;
    if let Some(version) = sig.version
        && version > 0
    {
        write!(f, "{version}, ")?;
    }
    write_identifier(f, &sig.function)?;
    if !sig.params.is_empty() {
        f.write_str("(")?;
        for (i, p) in sig.params.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            match p {
                AggregateParam::UInt(v) => write!(f, "{v}")?,
                AggregateParam::Int(v) => write!(f, "{v}")?,
                AggregateParam::Float(v) => write_float_param(f, *v)?,
                AggregateParam::String(s) => write_quoted(f, s)?,
                AggregateParam::Bool(v) => write!(f, "{v}")?,
                AggregateParam::Null => f.write_str("NULL")?,
            }
        }
        f.write_str(")")?;
    }
    for t in sig.args.iter() {
        write!(f, ", {t}")?;
    }
    f.write_str(")")
}

/**
 * Print a float aggregate parameter so parsing it back produces [`AggregateParam::Float`]
 * rather than an integer literal (for example `1.0` instead of `1`).
 */
fn write_float_param(f: &mut fmt::Formatter<'_>, v: f64) -> fmt::Result {
    let text = v.to_string();
    if v.is_finite() && !text.contains(['.', 'e', 'E']) {
        write!(f, "{text}.0")
    } else {
        f.write_str(&text)
    }
}

/**
 * `s` as a JSON path identifier, back-quoting a contextual keyword (`SKIP` in a
 * typed-path position, `REGEXP` right after `SKIP`) so parsing it back keeps its role.
 */
fn json_path(s: &str, keyword: &str) -> String {
    if is_plain_identifier(s) && !s.eq_ignore_ascii_case(keyword) {
        s.to_owned()
    } else {
        let mut out = String::with_capacity(s.len() + 2);
        write_escaped(&mut out, s, '`');
        out
    }
}

/**
 * True for a name that prints without back quotes: a letter or `_`, then letters,
 * digits, and `_`, and not `null` in any case (which would read as the keyword).
 */
pub(crate) fn is_plain_identifier(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && (b[0].is_ascii_alphabetic() || b[0] == b'_')
        && b[1..]
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'_')
        && !s.eq_ignore_ascii_case("null")
}

/** `s` as an identifier: bare when plain, otherwise back-quoted with escapes. */
pub(crate) fn identifier(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    if is_plain_identifier(s) {
        out.push_str(s);
    } else {
        write_escaped(&mut out, s, '`');
    }
    out
}

fn write_identifier(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    if is_plain_identifier(s) {
        f.write_str(s)
    } else {
        f.write_str(&identifier(s))
    }
}

/** `s` as a single-quoted string literal with backslash escapes: `'a\'b'`. */
pub(crate) fn quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    write_escaped(&mut out, s, '\'');
    out
}

fn write_quoted(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_str(&quoted(s))
}

/**
 * Write `s` between two `quote` characters, escaping the quote, the backslash, and
 * the control characters the engine escapes (`\b \f \n \r \t \0 \a \v`).
 */
fn write_escaped(out: &mut String, s: &str, quote: char) {
    out.push(quote);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\0"),
            '\u{7}' => out.push_str("\\a"),
            '\u{b}' => out.push_str("\\v"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
}

#[cfg(test)]
mod tests {
    use std::fmt::Write;

    use super::*;

    #[test]
    fn identifiers_and_strings_quote_like_reference() {
        assert_eq!(identifier("a"), "a");
        assert_eq!(identifier("_a1"), "_a1");
        assert_eq!(identifier("a b"), "`a b`");
        assert_eq!(identifier("1"), "`1`");
        assert_eq!(identifier("NULL"), "`NULL`");
        assert_eq!(identifier("a`b"), "`a\\`b`");
        assert_eq!(identifier("é"), "`é`");
        assert_eq!(quoted("a'b"), "'a\\'b'");
        assert_eq!(quoted("a\nb\\"), "'a\\nb\\\\'");
        let mut s = String::new();
        write!(s, "{}", DataType::Dynamic { max_types: 32 }).unwrap();
        assert_eq!(s, "Dynamic");
    }

    #[test]
    fn json_contextual_keyword_paths_round_trip() {
        for (input, expected) in [
            ("JSON(`SKIP` UInt8)", "JSON(`SKIP` UInt8)"),
            ("JSON(`skip` Array(UInt8))", "JSON(`skip` Array(UInt8))"),
            ("JSON(SKIP `REGEXP`)", "JSON(SKIP `REGEXP`)"),
            ("JSON(SKIP `regexp`)", "JSON(SKIP `regexp`)"),
        ] {
            let parsed = DataType::from_name(input).unwrap();
            let printed = parsed.to_string();
            assert_eq!(printed, expected);
            assert_eq!(DataType::from_name(&printed).unwrap(), parsed);
        }
    }

    #[test]
    fn aggregate_float_params_round_trip() {
        for (input, expected) in [
            (
                "AggregateFunction(quantile(1.0), Float64)",
                "AggregateFunction(quantile(1.0), Float64)",
            ),
            (
                "AggregateFunction(quantile(0.0), Float64)",
                "AggregateFunction(quantile(0.0), Float64)",
            ),
            (
                "AggregateFunction(quantile(-0.0), Float64)",
                "AggregateFunction(quantile(-0.0), Float64)",
            ),
            (
                "AggregateFunction(quantile(-1.0), Float64)",
                "AggregateFunction(quantile(-1.0), Float64)",
            ),
            (
                "AggregateFunction(quantiles(0.5, 0.9), Float64)",
                "AggregateFunction(quantiles(0.5, 0.9), Float64)",
            ),
        ] {
            let parsed = DataType::from_name(input).unwrap();
            let printed = parsed.to_string();
            assert_eq!(printed, expected);
            assert_eq!(DataType::from_name(&printed).unwrap(), parsed);
        }
    }
}
