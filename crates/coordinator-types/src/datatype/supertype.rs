/*!
 * Common types of several types: the least supertype every input converts to without
 * loss, and the most narrow subtype used by `array_intersect`.
 *
 * The supertype rules are the engine's `getLeastSupertype`, in its order: equal types,
 * `Dynamic`, `Nothing`, arrays, tuples, maps, `LowCardinality`, `Nullable`, `JSON`,
 * then the scalar families (strings, dates and times, decimals, numbers, intervals).
 * When no lossless type exists the strict mode fails with `NO_COMMON_TYPE`, and the
 * variant mode (`use_variant_as_common_type = 1`, the engine's default) returns a
 * `Variant` of the inputs. The subtype rules follow `getMostSubtype`, including numeric
 * narrowing and removal of `LowCardinality`.
 */

use std::collections::BTreeSet;
use std::sync::Arc;

use super::{DataType, JsonDef, TupleDef};
use crate::{Error, ErrorCode, Result};

/** What [`least_supertype`] does when no lossless common type exists. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupertypeMode {
    /** Fail with `NO_COMMON_TYPE`. */
    Strict,
    /** Return a `Variant` of the inputs. */
    Variant,
}

/**
 * The least supertype of `types`.
 *
 * # Errors
 *
 * `NO_COMMON_TYPE` in [`SupertypeMode::Strict`] when no lossless common type exists,
 * and in [`SupertypeMode::Variant`] when not even a `Variant` can hold the inputs
 * (more than 255 distinct members).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{least_supertype, DataType, SupertypeMode};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let common = least_supertype(&[t("UInt8"), t("Int8")], SupertypeMode::Strict).unwrap();
 * assert_eq!(common, t("Int16"));
 * let common = least_supertype(&[t("Nullable(Nothing)"), t("String")], SupertypeMode::Strict).unwrap();
 * assert_eq!(common, t("Nullable(String)"));
 * assert!(least_supertype(&[t("UInt8"), t("String")], SupertypeMode::Strict).is_err());
 * let common = least_supertype(&[t("UInt8"), t("String")], SupertypeMode::Variant).unwrap();
 * assert_eq!(common, t("Variant(String, UInt8)"));
 * ```
 */
pub fn least_supertype(types: &[DataType], mode: SupertypeMode) -> Result<DataType> {
    if let Some(t) = try_supertype(types) {
        return Ok(t);
    }
    let names = types
        .iter()
        .map(|t| t.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    match mode {
        SupertypeMode::Strict => Err(Error::new(
            ErrorCode::NoCommonType,
            format!("There is no supertype for types {names}"),
        )),
        SupertypeMode::Variant => {
            let mut members = Vec::with_capacity(types.len());
            for t in types {
                match t {
                    // A variant contributes its members: variants do not nest.
                    DataType::Variant(def) => members.extend(def.members.iter().cloned()),
                    t => members.push(remove_nullable_or_lc_nullable(t)),
                }
            }
            DataType::variant(members).map_err(|e| {
                Error::new(
                    ErrorCode::NoCommonType,
                    format!("There is no supertype for types {names}: {}", e.message()),
                )
            })
        }
    }
}

/** `T` for `Nullable(T)`, `LowCardinality(T)` for `LowCardinality(Nullable(T))`, else the type itself. */
fn remove_nullable_or_lc_nullable(t: &DataType) -> DataType {
    match t {
        DataType::Nullable(inner) => (**inner).clone(),
        DataType::LowCardinality(inner) if inner.is_nullable() => {
            DataType::LowCardinality(Arc::new(inner.remove_nullable().clone()))
        }
        t => t.clone(),
    }
}

/**
 * True when the engine considers the types equal for supertype purposes: a domain
 * equals the type it is a view of (`Bool` is `UInt8`, `Point` is
 * `Tuple(Float64, Float64)`), and the zone of a `DateTime` does not count.
 */
pub(crate) fn storage_equals(a: &DataType, b: &DataType) -> bool {
    use DataType as T;
    match (a, b) {
        (T::Bool | T::UInt8, T::Bool | T::UInt8) => true,
        (T::DateTime(_), T::DateTime(_)) => true,
        (T::DateTime64(p, _), T::DateTime64(q, _)) => p == q,
        (T::Geo(_) | T::SimpleAggregateFunction(_), _)
        | (_, T::Geo(_) | T::SimpleAggregateFunction(_)) => {
            storage_equals(&a.storage_type(), &b.storage_type())
        }
        (T::Nullable(x), T::Nullable(y))
        | (T::LowCardinality(x), T::LowCardinality(y))
        | (T::Array(x), T::Array(y)) => storage_equals(x, y),
        (T::Tuple(x), T::Tuple(y)) => {
            x.names == y.names
                && x.elements.len() == y.elements.len()
                && x.elements
                    .iter()
                    .zip(y.elements.iter())
                    .all(|(p, q)| storage_equals(p, q))
        }
        (T::Map(x), T::Map(y)) => {
            storage_equals(&x.key, &y.key) && storage_equals(&x.value, &y.value)
        }
        _ => a == b,
    }
}

/** The least supertype, or `None` when there is no lossless one. */
pub(crate) fn try_supertype(types: &[DataType]) -> Option<DataType> {
    if types.is_empty() {
        return Some(DataType::Nothing);
    }
    if types[1..].iter().all(|t| storage_equals(t, &types[0])) {
        return Some(types[0].clone());
    }

    // Dynamic absorbs everything.
    let dynamic = types.iter().filter_map(|t| match t {
        DataType::Dynamic { max_types } => Some(*max_types),
        _ => None,
    });
    if let Some(max_types) = dynamic.max() {
        return Some(DataType::Dynamic { max_types });
    }

    // Nothing (an empty array's element) adds no constraint.
    if types.iter().any(|t| matches!(t, DataType::Nothing)) {
        let rest: Vec<DataType> = types
            .iter()
            .filter(|t| !matches!(t, DataType::Nothing))
            .cloned()
            .collect();
        return try_supertype(&rest);
    }

    // The geometry domains and SimpleAggregateFunction compute as the types they view.
    if types
        .iter()
        .any(|t| matches!(t, DataType::Geo(_) | DataType::SimpleAggregateFunction(_)))
    {
        let storage: Vec<DataType> = types.iter().map(DataType::storage_type).collect();
        return try_supertype(&storage);
    }

    // Arrays: all or none.
    if types.iter().any(|t| matches!(t, DataType::Array(_))) {
        let mut elements = Vec::with_capacity(types.len());
        for t in types {
            let DataType::Array(e) = t else { return None };
            elements.push((**e).clone());
        }
        return try_supertype(&elements).map(DataType::array);
    }

    // Tuples, possibly Nullable, mixed only with NULL.
    if types
        .iter()
        .any(|t| matches!(t.remove_nullable(), DataType::Tuple(_)))
    {
        return tuple_supertype(types);
    }

    // Maps: all or none.
    if types.iter().any(|t| matches!(t, DataType::Map(_))) {
        let mut keys = Vec::with_capacity(types.len());
        let mut values = Vec::with_capacity(types.len());
        for t in types {
            let DataType::Map(def) = t else { return None };
            keys.push(def.key.clone());
            values.push(def.value.clone());
        }
        return DataType::map(try_supertype(&keys)?, try_supertype(&values)?).ok();
    }

    // LowCardinality: kept only when every input has it. This comes before Nullable
    // because LowCardinality may hold a Nullable but not the other way round.
    if types
        .iter()
        .any(|t| matches!(t, DataType::LowCardinality(_)))
    {
        let all = types
            .iter()
            .all(|t| matches!(t, DataType::LowCardinality(_)));
        let inner: Vec<DataType> = types
            .iter()
            .map(|t| t.remove_low_cardinality().clone())
            .collect();
        let common = try_supertype(&inner)?;
        return if all {
            DataType::low_cardinality(common).ok()
        } else {
            Some(common)
        };
    }

    // Nullable: the supertype of the non-NULL parts, made Nullable (a Variant already holds NULL).
    if types.iter().any(DataType::is_nullable) {
        let inner: Vec<DataType> = types
            .iter()
            .filter(|t| !matches!(t, DataType::Nullable(n) if matches!(**n, DataType::Nothing)))
            .map(|t| t.remove_nullable().clone())
            .collect();
        let common = try_supertype(&inner)?;
        if matches!(common, DataType::Variant(_)) {
            return Some(common);
        }
        return DataType::nullable(common).ok();
    }

    // JSON: all or none; typed paths and skips intersect, limits take the maximum.
    if types.iter().any(|t| matches!(t, DataType::Json(_))) {
        return json_supertype(types);
    }

    scalar_supertype(types)
}

fn tuple_supertype(types: &[DataType]) -> Option<DataType> {
    let mut first: Option<&TupleDef> = None;
    let mut names: Option<Box<[Box<str>]>> = None;
    let mut columns: Vec<Vec<DataType>> = Vec::new();
    let mut have_nullable = false;
    for t in types {
        if t.is_nullable() {
            have_nullable = true;
        }
        match t.remove_nullable() {
            DataType::Tuple(def) => {
                match first {
                    None => {
                        first = Some(def);
                        names = def.names.clone();
                        columns = vec![Vec::with_capacity(types.len()); def.elements.len()];
                    }
                    Some(f) => {
                        if f.elements.len() != def.elements.len() {
                            return None;
                        }
                        // Different names, or names on some tuples only, give an unnamed tuple.
                        if names.is_some() && names != def.names {
                            names = None;
                        }
                    }
                }
                for (column, e) in columns.iter_mut().zip(def.elements.iter()) {
                    column.push(e.clone());
                }
            }
            DataType::Nothing => {}
            _ => return None,
        }
    }
    let elements = columns
        .iter()
        .map(|c| try_supertype(c))
        .collect::<Option<Vec<_>>>()?;
    let tuple = DataType::tuple(elements, names.map(|n| n.into_vec())).ok()?;
    if have_nullable {
        DataType::nullable(tuple).ok()
    } else {
        Some(tuple)
    }
}

fn json_supertype(types: &[DataType]) -> Option<DataType> {
    let mut defs = Vec::with_capacity(types.len());
    for t in types {
        let DataType::Json(def) = t else { return None };
        defs.push(def);
    }
    let mut merged: JsonDef = (**defs[0]).clone();
    for def in &defs[1..] {
        let mut typed = Vec::new();
        for (path, t) in merged.typed_paths.iter() {
            if let Some((_, other)) = def.typed_paths.iter().find(|(p, _)| p == path)
                && let Some(common) = try_supertype(&[t.clone(), other.clone()])
            {
                typed.push((path.clone(), common));
            }
        }
        merged.typed_paths = typed.into();
        let skip: BTreeSet<&Box<str>> = def.skip_paths.iter().collect();
        merged.skip_paths = merged
            .skip_paths
            .iter()
            .filter(|p| skip.contains(p))
            .cloned()
            .collect();
        let regexps: BTreeSet<&crate::Regex> = def.skip_regexps.iter().collect();
        merged.skip_regexps = merged
            .skip_regexps
            .iter()
            .filter(|p| regexps.contains(p))
            .cloned()
            .collect();
        merged.max_dynamic_paths = merged.max_dynamic_paths.max(def.max_dynamic_paths);
        merged.max_dynamic_types = merged.max_dynamic_types.max(def.max_dynamic_types);
    }
    Some(DataType::Json(Arc::new(merged)))
}

/** The non-recursive rules: strings, dates and times, decimals, numbers, intervals. */
fn scalar_supertype(types: &[DataType]) -> Option<DataType> {
    use DataType as T;

    // Strings, with enums: always String.
    let stringy = |t: &DataType| {
        matches!(
            t,
            T::String | T::FixedString(_) | T::Enum8(_) | T::Enum16(_)
        )
    };
    if types.iter().any(DataType::is_string_or_fixed_string) {
        return types.iter().all(stringy).then_some(T::String);
    }

    // Dates and times.
    let temporal = |t: &DataType| {
        matches!(
            t,
            T::Date | T::Date32 | T::DateTime(_) | T::DateTime64(..) | T::Time | T::Time64(_)
        )
    };
    if types.iter().any(temporal) {
        if !types.iter().all(temporal) {
            return None;
        }
        return temporal_supertype(types);
    }

    // Decimals, with integers of up to 64 bits.
    if types.iter().any(DataType::is_decimal) {
        return decimal_supertype(types);
    }

    if let Some(t) = numeric_supertype(types) {
        return Some(t);
    }

    // Intervals: the finest kind present. the engine applies this whatever the other
    // types are (their values then fail to convert), and so does this rule.
    let mut finest: Option<super::IntervalKind> = None;
    let mut calendar = false;
    for t in types {
        if let T::Interval(kind) = t {
            if kind.months().is_some() {
                calendar = true;
            }
            finest = Some(finest.map_or(*kind, |f| f.min(*kind)));
        }
    }
    let finest = finest?;
    if calendar && finest.months().is_none() {
        // A month has no fixed number of days, so Month and Day have no common unit.
        return None;
    }
    Some(T::Interval(finest))
}

fn temporal_supertype(types: &[DataType]) -> Option<DataType> {
    use DataType as T;
    let has = |f: fn(&DataType) -> bool| types.iter().any(f);
    let date = has(|t| matches!(t, T::Date));
    let date32 = has(|t| matches!(t, T::Date32));
    let datetime = has(|t| matches!(t, T::DateTime(_)));
    let datetime64 = has(|t| matches!(t, T::DateTime64(..)));
    let time = has(|t| matches!(t, T::Time));
    let time64 = has(|t| matches!(t, T::Time64(_)));

    if (date || date32) && (time || time64) {
        return None;
    }
    if !date && !date32 && !datetime && !datetime64 {
        // Time and Time64 only.
        if !time64 {
            return Some(T::Time);
        }
        let (index, scale) = max_scale(types);
        return Some(if time {
            T::Time64(scale)
        } else {
            types[index].clone()
        });
    }
    if !datetime && !datetime64 && !time && !time64 {
        return Some(if date32 { T::Date32 } else { T::Date });
    }
    if !datetime64 && !date32 && !time64 && !time {
        // Date and DateTime: the first DateTime, keeping its zone.
        return types.iter().find(|t| matches!(t, T::DateTime(_))).cloned();
    }
    if datetime && date32 && !datetime64 && !time && !time64 {
        return Some(T::DateTime64(0, None));
    }
    let (index, scale) = max_scale(types);
    if matches!(types[index], T::DateTime64(..)) {
        return Some(types[index].clone());
    }
    // The finest scale came from Time64 (or no input is scaled): keep the zone of the
    // first DateTime or DateTime64.
    let zone = types.iter().find_map(|t| match t {
        T::DateTime(tz) | T::DateTime64(_, tz) => Some(tz.clone()),
        _ => None,
    });
    Some(T::DateTime64(scale, zone.flatten()))
}

/** The position and the scale of the last of the finest-scaled `DateTime64`/`Time64` inputs (0, 0 when none is scaled). */
fn max_scale(types: &[DataType]) -> (usize, u8) {
    let mut best = (0, 0);
    for (i, t) in types.iter().enumerate() {
        let scale = match t {
            DataType::DateTime64(p, _) | DataType::Time64(p) => *p,
            _ => continue,
        };
        if scale >= best.1 {
            best = (i, scale);
        }
    }
    best
}

fn decimal_supertype(types: &[DataType]) -> Option<DataType> {
    use super::DecimalWidth as W;
    use DataType as T;
    let mut widest = W::W32;
    let mut max_scale = 0u32;
    // The integer that needs the most digits: the last of these present, in this order.
    const INT_ORDER: [(DataType, u32); 8] = [
        (T::Int8, 3),
        (T::UInt8, 3),
        (T::Int16, 5),
        (T::UInt16, 5),
        (T::Int32, 10),
        (T::UInt32, 10),
        (T::Int64, 19),
        (T::UInt64, 20),
    ];
    let mut max_int: Option<usize> = None;
    for t in types {
        match t {
            T::Decimal { precision, scale } => {
                widest = widest.max(W::of_precision(*precision));
                max_scale = max_scale.max(*scale as u32);
            }
            t => {
                let t = if matches!(t, T::Bool) { &T::UInt8 } else { t };
                let i = INT_ORDER.iter().position(|(it, _)| it == t)?;
                max_int = Some(max_int.map_or(i, |m| m.max(i)));
            }
        }
    }
    let int_digits = max_int.map_or(0, |i| INT_ORDER[i].1);
    let mut min_precision = max_scale + int_digits;
    if max_scale == 0 {
        // The engine's special cases: Int32 fits Decimal32, Int64 fits Decimal64.
        match max_int.map(|i| &INT_ORDER[i].0) {
            Some(T::Int32) => min_precision = 9,
            Some(T::Int64) => min_precision = 18,
            _ => {}
        }
    }
    if min_precision > 76 {
        return None;
    }
    let width = if widest == W::W256 || min_precision > 38 {
        W::W256
    } else if widest == W::W128 || min_precision > 18 {
        W::W128
    } else if widest == W::W64 || min_precision > 9 {
        W::W64
    } else {
        W::W32
    };
    Some(T::Decimal {
        precision: width.max_precision(),
        scale: max_scale as u8,
    })
}

/**
 * Numbers (with `Bool` as `UInt8`, `IPv4` as `UInt32`, and enums as their signed
 * integers): the smallest type holding every input exactly. A signed and an unsigned
 * integer of the same width widen to the next signed width, except at 64 bits, where
 * there is no common type (128-bit arithmetic is not chosen implicitly).
 */
fn numeric_supertype(types: &[DataType]) -> Option<DataType> {
    use DataType as T;
    let mut signed = 0u32;
    let mut unsigned = 0u32;
    let mut mantissa = 0u32;
    let mut has_f16 = false;
    let mut has_bf16 = false;
    let mut all_numbers = true;
    for t in types {
        match t {
            T::UInt8 | T::Bool => unsigned = unsigned.max(8),
            T::UInt16 => unsigned = unsigned.max(16),
            T::UInt32 | T::IPv4 => unsigned = unsigned.max(32),
            T::UInt64 => unsigned = unsigned.max(64),
            T::UInt128 => unsigned = unsigned.max(128),
            T::UInt256 => unsigned = unsigned.max(256),
            T::Int8 | T::Enum8(_) => signed = signed.max(8),
            T::Int16 | T::Enum16(_) => signed = signed.max(16),
            T::Int32 => signed = signed.max(32),
            T::Int64 => signed = signed.max(64),
            T::Int128 => signed = signed.max(128),
            T::Int256 => signed = signed.max(256),
            T::Float16 => {
                has_f16 = true;
                mantissa = mantissa.max(11);
            }
            T::BFloat16 => {
                has_bf16 = true;
                mantissa = mantissa.max(8);
            }
            T::Float32 => mantissa = mantissa.max(24),
            T::Float64 => mantissa = mantissa.max(53),
            _ => all_numbers = false,
        }
    }
    if signed == 0 && unsigned == 0 && mantissa == 0 {
        return None;
    }
    if !all_numbers {
        return None;
    }
    let mut bits = signed.max(unsigned);
    if signed > 0 && unsigned >= signed {
        if bits == 64 {
            return None;
        }
        bits += 1;
    }
    if mantissa > 0 {
        let mut needed = bits.max(mantissa);
        // BFloat16 has an 8-bit exponent that Float16 (5-bit exponent) cannot hold,
        // and Float16 has an 11-bit significand that BFloat16 (8-bit) cannot hold.
        if has_bf16 && (has_f16 || needed > 8) {
            needed = needed.max(24);
        }
        return match needed {
            0..=8 => Some(T::BFloat16),
            9..=11 => Some(T::Float16),
            12..=24 => Some(T::Float32),
            25..=53 => Some(T::Float64),
            _ => None,
        };
    }
    let pick = |widths: [DataType; 6]| match bits {
        0..=8 => Some(widths[0].clone()),
        9..=16 => Some(widths[1].clone()),
        17..=32 => Some(widths[2].clone()),
        33..=64 => Some(widths[3].clone()),
        65..=128 => Some(widths[4].clone()),
        129..=256 => Some(widths[5].clone()),
        _ => None,
    };
    if signed > 0 {
        pick([T::Int8, T::Int16, T::Int32, T::Int64, T::Int128, T::Int256])
    } else {
        pick([
            T::UInt8,
            T::UInt16,
            T::UInt32,
            T::UInt64,
            T::UInt128,
            T::UInt256,
        ])
    }
}

/**
 * The most narrow common subtype of `types`, as used by `array_intersect`.
 *
 * Unlike [`least_supertype`], this chooses the smallest numeric representation and
 * keeps a result nullable only when every input is nullable. Recursive array and
 * tuple types are narrowed element by element.
 *
 * # Errors
 *
 * `NO_COMMON_TYPE` when the inputs have no common subtype.
 */
pub fn most_subtype(types: &[DataType]) -> Result<DataType> {
    try_most_subtype(types).ok_or_else(|| {
        let names = types
            .iter()
            .map(|t| t.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        Error::new(
            ErrorCode::NoCommonType,
            format!("There is no subtype for types {names}"),
        )
    })
}

/** The most narrow common subtype, or `None` when no such type exists. */
fn try_most_subtype(types: &[DataType]) -> Option<DataType> {
    use DataType as T;

    if types.is_empty() {
        return Some(T::Nothing);
    }
    if types.iter().any(|t| matches!(t, T::LowCardinality(_))) {
        let inner = types
            .iter()
            .map(|ty| ty.remove_low_cardinality().clone())
            .collect::<Vec<_>>();
        return try_most_subtype(&inner);
    }
    if types[1..].iter().all(|t| storage_equals(t, &types[0])) {
        return Some(types[0].clone());
    }
    if types.iter().any(|t| matches!(t, T::Nothing)) {
        return None;
    }

    if types.iter().any(|t| matches!(t, T::Array(_))) {
        let mut elements = Vec::with_capacity(types.len());
        for ty in types {
            let T::Array(element) = ty else { return None };
            elements.push((**element).clone());
        }
        return try_most_subtype(&elements).map(T::array);
    }

    if types.iter().any(|t| matches!(t, T::Tuple(_))) {
        let mut columns: Vec<Vec<DataType>> = Vec::new();
        for ty in types {
            let T::Tuple(def) = ty else { return None };
            if columns.is_empty() {
                columns = vec![Vec::with_capacity(types.len()); def.elements.len()];
            }
            if columns.len() != def.elements.len() {
                return None;
            }
            for (column, element) in columns.iter_mut().zip(def.elements.iter()) {
                column.push(element.clone());
            }
        }
        let elements = columns
            .iter()
            .map(|column| try_most_subtype(column))
            .collect::<Option<Vec<_>>>()?;
        return T::tuple(elements, None).ok();
    }

    if types.iter().any(T::is_nullable) {
        let all_nullable = types.iter().all(T::is_nullable);
        let inner = types
            .iter()
            .map(|ty| ty.remove_nullable().clone())
            .collect::<Vec<_>>();
        let common = try_most_subtype(&inner)?;
        return if all_nullable {
            T::nullable(common).ok()
        } else {
            Some(common)
        };
    }

    if types.iter().any(T::is_string_or_fixed_string) {
        if !types.iter().all(T::is_string_or_fixed_string) {
            return None;
        }
        let mut fixed: Option<&DataType> = None;
        for ty in types {
            if let T::FixedString(_) = ty {
                if fixed.is_some_and(|current| current != ty) {
                    return None;
                }
                fixed = Some(ty);
            }
        }
        return fixed.cloned().or(Some(T::String));
    }

    let temporal = |ty: &DataType| matches!(ty, T::Date | T::DateTime(_) | T::DateTime64(..));
    if types.iter().any(temporal) {
        return types.iter().all(temporal).then_some(T::Date);
    }

    let mut signed = 0u32;
    let mut unsigned = 0u32;
    let mut mantissa = 0u32;
    let mut all_numbers = true;
    let minimize = |current: &mut u32, value: u32| {
        *current = if *current == 0 {
            value
        } else {
            (*current).min(value)
        };
    };
    for ty in types {
        match ty {
            T::Bool | T::UInt8 => minimize(&mut unsigned, 8),
            T::UInt16 => minimize(&mut unsigned, 16),
            T::UInt32 => minimize(&mut unsigned, 32),
            T::UInt64 => minimize(&mut unsigned, 64),
            T::UInt128 => minimize(&mut unsigned, 128),
            T::UInt256 => minimize(&mut unsigned, 256),
            T::Int8 => minimize(&mut signed, 8),
            T::Int16 => minimize(&mut signed, 16),
            T::Int32 => minimize(&mut signed, 32),
            T::Int64 => minimize(&mut signed, 64),
            T::Int128 => minimize(&mut signed, 128),
            T::Int256 => minimize(&mut signed, 256),
            T::Float16 => minimize(&mut mantissa, 11),
            T::BFloat16 => minimize(&mut mantissa, 8),
            T::Float32 => minimize(&mut mantissa, 24),
            T::Float64 => minimize(&mut mantissa, 53),
            _ => all_numbers = false,
        }
    }
    if signed > 0 || unsigned > 0 || mantissa > 0 {
        if !all_numbers {
            return None;
        }
        if signed == 0 && unsigned == 0 {
            return match mantissa {
                0..=8 => Some(T::BFloat16),
                9..=11 => Some(T::Float16),
                12..=24 => Some(T::Float32),
                25..=53 => Some(T::Float64),
                _ => None,
            };
        }
        let pick = |widths: [DataType; 6], bits: u32| match bits {
            0..=8 => Some(widths[0].clone()),
            9..=16 => Some(widths[1].clone()),
            17..=32 => Some(widths[2].clone()),
            33..=64 => Some(widths[3].clone()),
            65..=128 => Some(widths[4].clone()),
            129..=256 => Some(widths[5].clone()),
            _ => None,
        };
        return if unsigned > 0 && (signed == 0 || unsigned <= signed) {
            pick(
                [
                    T::UInt8,
                    T::UInt16,
                    T::UInt32,
                    T::UInt64,
                    T::UInt128,
                    T::UInt256,
                ],
                unsigned,
            )
        } else {
            pick(
                [T::Int8, T::Int16, T::Int32, T::Int64, T::Int128, T::Int256],
                signed,
            )
        };
    }

    if types.iter().all(T::is_decimal) {
        let precision = types
            .iter()
            .map(|ty| match ty {
                T::Decimal { precision, .. } => *precision,
                _ => unreachable!(),
            })
            .min()?;
        let scale = types
            .iter()
            .map(|ty| match ty {
                T::Decimal { scale, .. } => *scale,
                _ => unreachable!(),
            })
            .min()?;
        return T::decimal(u64::from(precision), u64::from(scale)).ok();
    }
    None
}

#[cfg(test)]
mod float16_tests {
    use super::*;

    fn t(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    #[test]
    fn float16_supertypes_and_subtypes() {
        let sup = |a, b| least_supertype(&[t(a), t(b)], SupertypeMode::Strict);
        assert_eq!(sup("Float16", "Float16").unwrap(), t("Float16"));
        assert_eq!(sup("Float16", "UInt8").unwrap(), t("Float16"));
        assert_eq!(sup("Float16", "Int8").unwrap(), t("Float16"));
        assert_eq!(sup("Float16", "Bool").unwrap(), t("Float16"));
        assert_eq!(sup("Float16", "UInt16").unwrap(), t("Float32"));
        assert_eq!(sup("Float16", "Int16").unwrap(), t("Float32"));
        assert_eq!(sup("Float16", "BFloat16").unwrap(), t("Float32"));
        assert_eq!(sup("Float16", "Float32").unwrap(), t("Float32"));
        assert_eq!(sup("Float16", "Int32").unwrap(), t("Float64"));
        assert_eq!(sup("Float16", "Float64").unwrap(), t("Float64"));
        assert!(sup("Float16", "Int64").is_err());
        assert_eq!(
            least_supertype(
                &[t("BFloat16"), t("Int8"), t("UInt8")],
                SupertypeMode::Strict
            )
            .unwrap(),
            t("Float32")
        );
        assert_eq!(
            least_supertype(
                &[t("Float16"), t("Int8"), t("UInt8")],
                SupertypeMode::Strict
            )
            .unwrap(),
            t("Float16")
        );

        assert_eq!(
            most_subtype(&[t("Float16"), t("Float32")]).unwrap(),
            t("Float16")
        );
        assert_eq!(
            most_subtype(&[t("Float16"), t("Float64")]).unwrap(),
            t("Float16")
        );
        assert_eq!(
            most_subtype(&[t("Float16"), t("UInt8")]).unwrap(),
            t("UInt8")
        );
    }
}
