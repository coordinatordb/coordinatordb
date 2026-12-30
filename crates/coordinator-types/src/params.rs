/*!
 * Bound query parameters ([`QueryParams`]) shared across the planner, engine,
 * facade, wire protocol, and HTTP layer.
 *
 * Positional parameters use 1-based indices (`$1`, `$2`, and sequential `?`
 * placeholders), while named parameters (`:name`, `@name`, `{name:Type}`, and
 * HTTP `param_<name>=<value>`) look up by exact parameter name.
 */

use std::collections::HashMap;
use std::sync::Arc;

use crate::{
    CastMode, Caster, DEFAULT_DYNAMIC_TYPES, DataType, Error, ErrorCode, JsonDef, MapDef, Result,
    SupertypeMode, TupleDef, Value, least_supertype, read_text_checked,
};

/**
 * One bound parameter value paired with an optional explicit [`DataType`].
 *
 * When `ty` is `None`, the binder infers the static type from [`ParamValue::value`]
 * via [`infer_value_type`]. When `ty` is `Some`, it preserves exact typed values
 * such as `Bool`, `Date`, `Decimal`, or narrow integers from `EXECUTE` or TCP v16.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct ParamValue {
    /** The runtime value bound to the placeholder. */
    pub value: Value,
    /** Explicit static type when known; inferred from `value` when `None`. */
    pub ty: Option<DataType>,
}

impl ParamValue {
    /** Wrap an untyped [`Value`]; its type will be inferred at bind time. */
    pub fn untyped(value: Value) -> Self {
        Self { value, ty: None }
    }

    /** Wrap a [`Value`] with an explicit static [`DataType`]. */
    pub fn typed(value: Value, ty: DataType) -> Self {
        Self {
            value,
            ty: Some(ty),
        }
    }

    /** Return the explicit type if present, or infer one from the runtime value. */
    pub fn data_type(&self) -> DataType {
        self.ty
            .clone()
            .unwrap_or_else(|| infer_value_type(&self.value))
    }
}

impl From<Value> for ParamValue {
    fn from(value: Value) -> Self {
        Self::untyped(value)
    }
}

/**
 * Parameters bound to a single SQL statement execution.
 *
 * Supports positional bindings (`$1`, `$2`, `?`), named bindings (`:name`, `@name`,
 * `{name:Type}`), and optional declared positional types from
 * `PREPARE name (T1, T2, ...)`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{DataType, QueryParams, Value};
 *
 * let params = QueryParams::positional([Value::Int64(42), Value::string("ada")]);
 * assert_eq!(params.resolve_positional(1).unwrap(), (Value::Int64(42), DataType::Int64));
 *
 * let named = QueryParams::named([("x", Value::string("10"))]);
 * assert_eq!(named.resolve_named("x", Some("Int64")).unwrap(), (Value::Int64(10), DataType::Int64));
 * ```
 */
#[derive(Debug, Clone, PartialEq, Default)]
pub struct QueryParams {
    /** 1-based positional arguments (`$1` maps to index `0`). */
    pub positional: Vec<ParamValue>,
    /** Optional declared SQL types for positional parameters (from `PREPARE`). */
    pub declared_types: Vec<DataType>,
    /** Named arguments keyed by parameter name without leading `:`, `@`, or `param_`. */
    pub named: HashMap<String, ParamValue>,
    /**
     * When `true` (used inside stored procedures and `DO` blocks), unresolved SQL column
     * references (`var` or `rec.field`) fall back to [`Self::named`] bindings after checking
     * tables, CTEs, and aliases in scope. Always `false` for ordinary queries.
     */
    pub resolve_bare_identifiers: bool,
}

impl QueryParams {
    /** Empty parameter set with no positional or named bindings. */
    pub fn empty() -> Self {
        Self::default()
    }

    /** Build positional parameters from an iterable of untyped values. */
    pub fn positional(values: impl IntoIterator<Item = Value>) -> Self {
        Self {
            positional: values.into_iter().map(ParamValue::untyped).collect(),
            declared_types: Vec::new(),
            named: HashMap::new(),
            resolve_bare_identifiers: false,
        }
    }

    /** Build positional parameters from `(Value, DataType)` pairs. */
    pub fn positional_typed(values: impl IntoIterator<Item = (Value, DataType)>) -> Self {
        Self {
            positional: values
                .into_iter()
                .map(|(v, ty)| ParamValue::typed(v, ty))
                .collect(),
            declared_types: Vec::new(),
            named: HashMap::new(),
            resolve_bare_identifiers: false,
        }
    }

    /** Build named parameters from `(name, Value)` pairs. */
    pub fn named<K: Into<String>>(pairs: impl IntoIterator<Item = (K, Value)>) -> Self {
        Self {
            positional: Vec::new(),
            declared_types: Vec::new(),
            named: pairs
                .into_iter()
                .map(|(k, v)| (k.into(), ParamValue::untyped(v)))
                .collect(),
            resolve_bare_identifiers: false,
        }
    }

    /** Build named parameters from `(name, Value, DataType)` triples. */
    pub fn named_typed<K: Into<String>>(
        pairs: impl IntoIterator<Item = (K, Value, DataType)>,
    ) -> Self {
        Self {
            positional: Vec::new(),
            declared_types: Vec::new(),
            named: pairs
                .into_iter()
                .map(|(k, v, ty)| (k.into(), ParamValue::typed(v, ty)))
                .collect(),
            resolve_bare_identifiers: false,
        }
    }

    /** Enable or disable bare-identifier fallback for procedural SQL execution. */
    pub fn with_bare_identifiers(mut self, enabled: bool) -> Self {
        self.resolve_bare_identifiers = enabled;
        self
    }

    /** Attach declared positional types (from `PREPARE name (T1, T2, ...)`). */
    pub fn with_declared_types(mut self, declared_types: Vec<DataType>) -> Self {
        self.declared_types = declared_types;
        self
    }

    /** Whether neither positional nor named bindings are present. */
    pub fn is_empty(&self) -> bool {
        self.positional.is_empty() && self.named.is_empty()
    }

    /**
     * Resolve a 1-based positional parameter (`$1`, `$2`, or sequential `?`).
     *
     * If `declared_types` specifies a target type for this position, the bound
     * value is coerced to that type.
     *
     * # Errors
     *
     * - `UNKNOWN_QUERY_PARAMETER` - `index` is `0` or exceeds `positional.len()`.
     * - `CANNOT_CONVERT_TYPE` or a text-parse error - the bound value cannot be
     *   converted to the declared type.
     */
    pub fn resolve_positional(&self, index: u32) -> Result<(Value, DataType)> {
        let Some(slot) = index.checked_sub(1).map(|i| i as usize) else {
            return Err(Error::new(
                ErrorCode::UnknownQueryParameter,
                "Positional query parameter index must be >= 1",
            ));
        };
        let Some(param) = self.positional.get(slot) else {
            return Err(Error::new(
                ErrorCode::UnknownQueryParameter,
                format!("Query parameter ${index} is not bound"),
            ));
        };
        let from_ty = param.data_type();
        if let Some(target) = self.declared_types.get(slot) {
            let converted = coerce_param_value(param.value.clone(), &from_ty, target)?;
            Ok((converted, target.clone()))
        } else {
            Ok((param.value.clone(), from_ty))
        }
    }

    /**
     * Resolve a named parameter (`:name`, `@name`, or `{name:Type}`).
     *
     * When `type_name` is `Some`, it is parsed as a [`DataType`] and the bound
     * value is coerced to that target type.
     *
     * # Errors
     *
     * - `UNKNOWN_QUERY_PARAMETER` - `name` is not present in [`Self::named`].
     * - `UNKNOWN_TYPE` / `INVALID_TYPE_DEFINITION` - `type_name` is invalid.
     * - `CANNOT_CONVERT_TYPE` or a text-parse error - the bound value cannot be
     *   converted to the declared type.
     */
    pub fn resolve_named(&self, name: &str, type_name: Option<&str>) -> Result<(Value, DataType)> {
        let param = self.named.get(name).or_else(|| {
            if self.resolve_bare_identifiers {
                self.named.get(&name.to_ascii_lowercase())
            } else {
                None
            }
        });
        let Some(param) = param else {
            return Err(Error::new(
                ErrorCode::UnknownQueryParameter,
                format!("Query parameter '{name}' is not bound"),
            ));
        };
        let from_ty = param.data_type();
        if let Some(ty_str) = type_name {
            let target = DataType::from_name(ty_str)?;
            let converted = coerce_param_value(param.value.clone(), &from_ty, &target)?;
            Ok((converted, target))
        } else {
            Ok((param.value.clone(), from_ty))
        }
    }

    /**
     * Resolve an unqualified identifier or `record.field` reference against [`Self::named`]
     * when [`Self::resolve_bare_identifiers`] is enabled.
     *
     * Lookup checks the exact key first and then an ASCII-lowercased key so procedural
     * variables work case-insensitively without affecting ordinary SQL queries.
     */
    pub fn lookup_bare(&self, table: Option<&str>, name: &str) -> Option<(Value, DataType)> {
        if !self.resolve_bare_identifiers || self.named.is_empty() {
            return None;
        }
        let param = match table {
            None => self
                .named
                .get(name)
                .or_else(|| self.named.get(&name.to_ascii_lowercase())),
            Some(qualifier) => {
                let exact = format!("{qualifier}.{name}");
                self.named.get(&exact).or_else(|| {
                    let lower = format!(
                        "{}.{}",
                        qualifier.to_ascii_lowercase(),
                        name.to_ascii_lowercase()
                    );
                    self.named.get(&lower)
                })
            }
        }?;
        Some((param.value.clone(), param.data_type()))
    }
}

/**
 * Infer a default [`DataType`] for an untyped [`Value`] passed through the Rust API.
 */
pub fn infer_value_type(value: &Value) -> DataType {
    match value {
        Value::Null => DataType::Nothing.make_nullable(),
        Value::UInt64(_) => DataType::UInt64,
        Value::Int64(_) => DataType::Int64,
        Value::Float64(_) => DataType::Float64,
        Value::UInt128(_) => DataType::UInt128,
        Value::Int128(_) => DataType::Int128,
        Value::UInt256(_) => DataType::UInt256,
        Value::Int256(_) => DataType::Int256,
        Value::String(_) => DataType::String,
        Value::Array(items) => {
            if items.is_empty() {
                DataType::Array(Arc::new(DataType::Nothing))
            } else {
                let elem_types: Vec<DataType> = items.iter().map(infer_value_type).collect();
                let elem = least_supertype(&elem_types, SupertypeMode::Strict).unwrap_or(
                    DataType::Dynamic {
                        max_types: DEFAULT_DYNAMIC_TYPES,
                    },
                );
                DataType::Array(Arc::new(elem))
            }
        }
        Value::Tuple(items) => {
            let elements: Box<[DataType]> = items.iter().map(infer_value_type).collect();
            DataType::Tuple(Arc::new(TupleDef {
                elements,
                names: None,
            }))
        }
        Value::Map(entries) => {
            if entries.is_empty() {
                DataType::Map(Arc::new(MapDef {
                    key: DataType::Nothing,
                    value: DataType::Nothing,
                }))
            } else {
                let key_types: Vec<DataType> =
                    entries.iter().map(|(k, _)| infer_value_type(k)).collect();
                let val_types: Vec<DataType> =
                    entries.iter().map(|(_, v)| infer_value_type(v)).collect();
                let raw_key =
                    least_supertype(&key_types, SupertypeMode::Strict).unwrap_or(DataType::String);
                // Map keys cannot be Nullable or LowCardinality(Nullable).
                let key = if raw_key.is_only_null() {
                    DataType::String
                } else {
                    raw_key.remove_low_cardinality().remove_nullable().clone()
                };
                let val = least_supertype(&val_types, SupertypeMode::Strict).unwrap_or(
                    DataType::Dynamic {
                        max_types: DEFAULT_DYNAMIC_TYPES,
                    },
                );
                DataType::Map(Arc::new(MapDef { key, value: val }))
            }
        }
        Value::Dynamic(_) => DataType::Dynamic {
            max_types: DEFAULT_DYNAMIC_TYPES,
        },
        Value::Json(_) => DataType::Json(Arc::new(JsonDef::default())),
        Value::Bitmap(_) => DataType::Bitmap,
        Value::Variant(_) | Value::AggState(_) => DataType::String,
    }
}

/**
 * Coerce a bound parameter `value` of type `from_ty` into `target`.
 *
 * Strings (including HTTP `param_<name>=<value>` strings) are parsed using exact
 * text parsing (`read_text_checked`), with `\N` accepted as `NULL` for `Nullable`
 * targets. Non-string values use [`CastMode::Accurate`] so out-of-range numbers
 * fail loudly rather than wrapping silently.
 *
 * # Errors
 *
 * - `CANNOT_CONVERT_TYPE` - NULL for a non-Nullable target, out-of-range integer,
 *   or incompatible type pair.
 * - Text-parse errors (`CANNOT_PARSE_NUMBER`, `CANNOT_PARSE_DATE`, etc.) when a
 *   string parameter cannot be parsed as `target`.
 */
pub fn coerce_param_value(value: Value, from_ty: &DataType, target: &DataType) -> Result<Value> {
    if value.is_null() {
        if target.holds_null() {
            return Ok(Value::Null);
        }
        return Err(Error::new(
            ErrorCode::CannotConvertType,
            format!("Cannot convert NULL to non-Nullable parameter type {target}"),
        ));
    }
    if from_ty == target {
        return Ok(value);
    }
    let from_base = from_ty.base();
    if matches!(from_base, DataType::String | DataType::FixedString(_)) {
        let raw_bytes = value.as_bytes().unwrap_or_default();
        let target_base = target.base();
        let bytes = if matches!(from_base, DataType::FixedString(_)) {
            let end = raw_bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
            &raw_bytes[..end]
        } else {
            raw_bytes
        };
        if target.holds_null() && bytes == b"\\N" {
            return Ok(Value::Null);
        }
        if matches!(target_base, DataType::String) {
            return Ok(Value::String(bytes.into()));
        }
        if target.is_nullable_or_lc_nullable() {
            return read_text_checked(target_base, bytes);
        }
        return read_text_checked(target, bytes);
    }
    Caster::new(from_ty, target, CastMode::Accurate)?.cast(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_string_param_trims_zero_padding_for_string_and_null_targets() {
        let fixed4 = DataType::FixedString(4);
        assert_eq!(
            coerce_param_value(Value::string("ab\0\0"), &fixed4, &DataType::String).unwrap(),
            Value::string("ab")
        );
        assert_eq!(
            coerce_param_value(Value::string("a\0b\0"), &fixed4, &DataType::String).unwrap(),
            Value::string("a\0b")
        );
        assert_eq!(
            coerce_param_value(
                Value::string("\\N\0\0"),
                &fixed4,
                &DataType::String.make_nullable()
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            coerce_param_value(Value::string("ab\0\0"), &fixed4, &fixed4).unwrap(),
            Value::string("ab\0\0")
        );
        assert_eq!(
            coerce_param_value(Value::string("ab\0\0"), &fixed4, &fixed4.make_nullable()).unwrap(),
            Value::string("ab\0\0")
        );
    }
}
