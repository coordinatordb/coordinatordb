/*!
 * Geospatial (GIS) and H3 hexagonal indexing scalar functions over [`DataType::Geo`]
 * domains (`Point`, `Ring`, `LineString`, `MultiPoint`, `MultiLineString`, `Polygon`,
 * `MultiPolygon`, `Geometry`) as well as raw coordinate tuples and arrays.
 *
 * Unlike generic scalar built-ins routed through [`coordinator_types::Dispatch`],
 * geospatial functions keep the exact [`GeoKind`] of each argument intact during
 * binding so `Ring`, `LineString`, and `MultiPoint` (which share `Array(Point)` storage)
 * remain distinct and `Geometry` arguments bind in O(1) without expanding 7^N variant
 * cross-products.
 */

use std::fmt;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer};
use coordinator_expr::{BoundScalar, FnContext, ScalarFunction, ScalarKernel};
use coordinator_types::{
    ArgType, Collation, DEFAULT_DYNAMIC_TYPES, DataType, Error, ErrorCode, Result, Value,
};

use crate::registry::FunctionRegistry;

mod constructive;
pub(crate) mod convert;
mod formats;
mod h3;
mod metrics;
mod predicates;
#[cfg(test)]
mod tests;

/** Register every geospatial and H3 scalar function in the built-in registry. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    metrics::register(reg);
    predicates::register(reg);
    constructive::register(reg);
    formats::register(reg);
    h3::register(reg);
}

/**
 * Per-row kernel closure produced by a [`GeoBuiltin`] after validating its unwrapped
 * argument types. Receives non-NULL values matching those unwrapped types.
 */
pub(crate) type GeoBody = Box<dyn Fn(&[Value]) -> Result<Value> + Send + Sync>;

/**
 * A deterministic geospatial or H3 scalar function that sees exact [`DataType::Geo`]
 * types (after stripping `LowCardinality` and `Nullable` wrappers, while keeping
 * `GeoKind::Geometry` intact).
 */
pub(crate) trait GeoBuiltin: Send + Sync + 'static {
    /**
     * Validate unwrapped argument types `args` and build the per-row evaluation body
     * together with its base (non-nullable) return type.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` when any argument type is not accepted, or
     * `WRONG_ARGUMENT_COUNT` for variadic arity constraints (such as `point_in_ellipses`).
     */
    fn build(&self, name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)>;
}

/** Wrap a [`GeoBuiltin`] as a registry [`ScalarFunction`]. */
pub(crate) fn geo_scalar(f: impl GeoBuiltin) -> Arc<dyn ScalarFunction> {
    Arc::new(GeoScalar(Arc::new(f)))
}

/** Build a [`GeoBody`] from a plain closure. */
pub(crate) fn geo_body(f: impl Fn(&[Value]) -> Result<Value> + Send + Sync + 'static) -> GeoBody {
    Box::new(f)
}

/** Adapter from [`GeoBuiltin`] to [`ScalarFunction`] preserving `DataType::Geo`. */
struct GeoScalar<F>(Arc<F>);

impl<F> fmt::Debug for GeoScalar<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(std::any::type_name::<F>())
    }
}

/** Runtime execution mode chosen at bind time for a [`GeoScalar`] call. */
enum GeoPlan {
    /** Always yields `Value::Null` (an argument is `Nothing` or `Nullable(Nothing)`). */
    AlwaysNull,
    /** No argument can hold `NULL`; call `body` directly. */
    Direct(GeoBody),
    /**
     * At least one argument can hold `NULL` (`Nullable`, `GeoKind::Geometry`, or
     * `Variant`), and the return type can hold `NULL`; any `NULL` input yields `NULL`.
     */
    NullPropagating(GeoBody),
    /**
     * At least one argument can hold `NULL`, but the return type cannot hold `NULL`
     * (for example `Array(UInt64)` or `MultiPolygon`); any `NULL` input yields `default`.
     */
    NullAsDefault { body: GeoBody, default: Value },
    /**
     * At least one argument is `Dynamic` or a user-defined `Variant`; re-dispatches per
     * row using the runtime value's concrete type.
     */
    Dynamic {
        builtin: Arc<dyn GeoBuiltin>,
        name: Box<str>,
        arg_types: Box<[DataType]>,
    },
}

/** Bound [`ScalarKernel`] for a geospatial function. */
struct BoundGeo {
    name: Box<str>,
    arg_types: Box<[DataType]>,
    collation: Collation,
    return_type: DataType,
    plan: GeoPlan,
}

impl fmt::Debug for BoundGeo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundGeo")
            .field("name", &self.name)
            .field("return_type", &self.return_type)
            .finish_non_exhaustive()
    }
}

impl<F: GeoBuiltin> ScalarFunction for GeoScalar<F> {
    fn bind(&self, name: &str, args: &[ArgType<'_>], collation: Collation) -> Result<BoundScalar> {
        let orig_types: Box<[DataType]> = args.iter().map(|a| a.ty.clone()).collect();

        // Check LowCardinality propagation rules (same contract as FunctionDefaults::standard).
        let has_lc = args
            .iter()
            .any(|a| matches!(a.ty, DataType::LowCardinality(_)));
        let full_lc = args
            .iter()
            .filter(|a| !a.constant && matches!(a.ty, DataType::LowCardinality(_)))
            .count();
        let full_other = args
            .iter()
            .filter(|a| !a.constant && !matches!(a.ty, DataType::LowCardinality(_)))
            .count();

        let no_lc: Vec<DataType> = args
            .iter()
            .map(|a| a.ty.remove_low_cardinality_recursive())
            .collect();

        // Handle Nothing and NULL literals before calling build.
        if no_lc.iter().any(|t| matches!(t, DataType::Nothing)) {
            return Ok(BoundScalar {
                return_type: DataType::Nothing,
                kernel: Arc::new(BoundGeo {
                    name: name.into(),
                    arg_types: orig_types,
                    collation,
                    return_type: DataType::Nothing,
                    plan: GeoPlan::AlwaysNull,
                }),
            });
        }
        if no_lc.iter().any(DataType::is_only_null) {
            let ret = DataType::Nullable(Arc::new(DataType::Nothing));
            return Ok(BoundScalar {
                return_type: ret.clone(),
                kernel: Arc::new(BoundGeo {
                    name: name.into(),
                    arg_types: orig_types,
                    collation,
                    return_type: ret,
                    plan: GeoPlan::AlwaysNull,
                }),
            });
        }

        // Dynamic or generic Variant arguments dispatch per row.
        let has_dynamic = no_lc
            .iter()
            .any(|t| matches!(t.remove_nullable(), DataType::Dynamic { .. }));
        let has_variant = no_lc
            .iter()
            .any(|t| matches!(t.remove_nullable(), DataType::Variant(_)));
        if has_dynamic || has_variant {
            let max_types = no_lc
                .iter()
                .filter_map(|t| match t.remove_nullable() {
                    DataType::Dynamic { max_types } => Some(*max_types),
                    _ => None,
                })
                .max()
                .unwrap_or(DEFAULT_DYNAMIC_TYPES);
            let return_type = DataType::Dynamic { max_types };
            return Ok(BoundScalar {
                return_type: return_type.clone(),
                kernel: Arc::new(BoundGeo {
                    name: name.into(),
                    arg_types: orig_types,
                    collation,
                    return_type: return_type.clone(),
                    plan: GeoPlan::Dynamic {
                        builtin: self.0.clone(),
                        name: name.into(),
                        arg_types: no_lc.into_boxed_slice(),
                    },
                }),
            });
        }

        let any_nullable_input = no_lc.iter().any(DataType::holds_null);
        let unwrapped: Vec<DataType> = no_lc.iter().map(|t| t.remove_nullable().clone()).collect();

        let (body, base_return) = self.0.build(name, &unwrapped)?;

        let mut return_type = if any_nullable_input {
            base_return.make_nullable()
        } else {
            base_return
        };

        if has_lc && full_lc <= 1 && full_other == 0 && return_type.can_be_inside_low_cardinality()
        {
            return_type = DataType::LowCardinality(Arc::new(return_type));
        }

        let plan = if !any_nullable_input {
            GeoPlan::Direct(body)
        } else if return_type.holds_null() {
            GeoPlan::NullPropagating(body)
        } else {
            GeoPlan::NullAsDefault {
                body,
                default: return_type.default_value(),
            }
        };

        Ok(BoundScalar {
            return_type: return_type.clone(),
            kernel: Arc::new(BoundGeo {
                name: name.into(),
                arg_types: orig_types,
                collation,
                return_type,
                plan,
            }),
        })
    }

    fn deterministic(&self) -> bool {
        true
    }
}

impl ScalarKernel for BoundGeo {
    fn signature(&self) -> Option<(&str, &[DataType], Collation)> {
        Some((&self.name, &self.arg_types, self.collation))
    }

    fn result_type(&self) -> Option<&DataType> {
        Some(&self.return_type)
    }

    fn call(&self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
        match &self.plan {
            GeoPlan::AlwaysNull => Ok(Value::Null),
            GeoPlan::Direct(body) => body(args),
            GeoPlan::NullPropagating(body) => {
                if args.iter().any(Value::is_null) {
                    return Ok(Value::Null);
                }
                body(args)
            }
            GeoPlan::NullAsDefault { body, default } => {
                if args.iter().any(Value::is_null) {
                    return Ok(default.clone());
                }
                body(args)
            }
            GeoPlan::Dynamic {
                builtin,
                name,
                arg_types,
            } => eval_dynamic(&**builtin, name, arg_types, args),
        }
    }

    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        if args.is_empty() {
            return Ok(Column::constant(ty.clone(), self.call(&[], ctx)?, rows));
        }
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            for (slot, column) in values.iter_mut().zip(args) {
                *slot = column.value(row)?;
            }
            output.push(self.call(&values, ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

/** Evaluate a row whose argument list contains `Dynamic` or generic `Variant` values. */
fn eval_dynamic(
    builtin: &dyn GeoBuiltin,
    name: &str,
    arg_types: &[DataType],
    args: &[Value],
) -> Result<Value> {
    let mut row_types = Vec::with_capacity(args.len());
    let mut row_values = Vec::with_capacity(args.len());
    for (ty, val) in arg_types.iter().zip(args.iter()) {
        if val.is_null() {
            return Ok(Value::Null);
        }
        let plain = ty.remove_nullable();
        match (plain, val) {
            (DataType::Dynamic { .. }, Value::Dynamic(inner)) => {
                row_types.push(inner.0.remove_low_cardinality_recursive());
                row_values.push(inner.1.clone());
            }
            (DataType::Variant(def), Value::Variant(inner)) => {
                let Some(member) = def.members.get(inner.0 as usize) else {
                    return Ok(Value::Null);
                };
                row_types.push(member.remove_low_cardinality_recursive());
                row_values.push(inner.1.clone());
            }
            _ => {
                row_types.push(plain.clone());
                row_values.push(val.clone());
            }
        }
    }
    let (body, result_ty) = builtin.build(name, &row_types)?;
    let v = body(&row_values)?;
    if v.is_null() {
        return Ok(Value::Null);
    }
    Ok(Value::Dynamic(Box::new((
        result_ty.remove_low_cardinality().remove_nullable().clone(),
        v,
    ))))
}

/** Return `INVALID_ARGUMENT` formatted with the SQL function name. */
pub(crate) fn invalid_arg(name: &str, msg: impl fmt::Display) -> Error {
    Error::new(ErrorCode::InvalidArgument, format!("{name}: {msg}"))
}

/** Return `INCORRECT_DATA` formatted with the SQL function name. */
pub(crate) fn incorrect_data(name: &str, msg: impl fmt::Display) -> Error {
    Error::new(ErrorCode::IncorrectData, format!("{name}: {msg}"))
}

/** Return `WRONG_ARGUMENT_COUNT` matching the registry's phrasing. */
pub(crate) fn wrong_arity(name: &str, msg: impl fmt::Display) -> Error {
    Error::new(
        ErrorCode::WrongArgumentCount,
        format!("wrong number of arguments to function {name}(): {msg}"),
    )
}

/** Return `TOO_LARGE_ARRAY_SIZE` formatted with the SQL function name. */
pub(crate) fn too_large_array(name: &str, msg: impl fmt::Display) -> Error {
    Error::new(ErrorCode::TooLargeArraySize, format!("{name}: {msg}"))
}

/** Convert any numeric [`Value`] into a finite `f64` coordinate or parameter. */
pub(crate) fn value_to_f64(val: &Value, ty: &DataType, name: &str) -> Result<f64> {
    let f = match (ty, val) {
        (DataType::Decimal { scale, .. }, Value::Int64(n)) => {
            (*n as f64) / 10f64.powi(i32::from(*scale))
        }
        (DataType::Decimal { scale, .. }, Value::Int128(_)) => {
            let n = val.as_i128().expect("Int128 value");
            (n as f64) / 10f64.powi(i32::from(*scale))
        }
        (DataType::Decimal { scale, .. }, Value::Int256(n)) => {
            let s = n.to_string();
            let raw: f64 = s
                .parse()
                .map_err(|_| invalid_arg(name, "decimal value cannot be represented as Float64"))?;
            raw / 10f64.powi(i32::from(*scale))
        }
        (_, Value::Float64(f)) => *f,
        (_, Value::Int64(n)) => *n as f64,
        (_, Value::UInt64(n)) => *n as f64,
        (_, Value::Int128(_)) => val.as_i128().expect("Int128 value") as f64,
        (_, Value::UInt128(_)) => val.as_u128().expect("UInt128 value") as f64,
        (_, Value::Int256(n)) => n
            .to_string()
            .parse::<f64>()
            .map_err(|_| invalid_arg(name, "integer value cannot be represented as Float64"))?,
        (_, Value::UInt256(n)) => n
            .to_string()
            .parse::<f64>()
            .map_err(|_| invalid_arg(name, "integer value cannot be represented as Float64"))?,
        _ => {
            return Err(Error::internal(format!(
                "{name}: expected numeric value for type {ty}"
            )));
        }
    };
    if !f.is_finite() {
        return Err(invalid_arg(name, "coordinate or parameter must be finite"));
    }
    Ok(f)
}

/** Validate WGS84 geographic coordinates: longitude in `[-180, 180]`, latitude in `[-90, 90]`. */
pub(crate) fn validate_lon_lat(lon: f64, lat: f64, name: &str) -> Result<(f64, f64)> {
    if !lon.is_finite() || !(-180.0..=180.0).contains(&lon) {
        return Err(invalid_arg(
            name,
            format!("longitude {lon} is out of range [-180, 180]"),
        ));
    }
    if !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
        return Err(invalid_arg(
            name,
            format!("latitude {lat} is out of range [-90, 90]"),
        ));
    }
    Ok((lon, lat))
}

/** Function pointer signature for building a geospatial scalar kernel. */
pub(crate) type GeoBuildFn = fn(&str, &[DataType]) -> Result<(GeoBody, DataType)>;

/**
 * Convenience builder wrapping a function pointer [`GeoBuildFn`] as a [`GeoBuiltin`].
 */
pub(crate) struct GeoFn(pub GeoBuildFn);

impl GeoBuiltin for GeoFn {
    fn build(&self, name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
        (self.0)(name, args)
    }
}

/** Register a [`GeoFn`] helper under `name` and `arity`. */
pub(crate) fn add_geo(
    reg: &mut FunctionRegistry,
    name: &str,
    arity: crate::registry::Arity,
    build: GeoBuildFn,
) {
    reg.add_scalar(name, arity, geo_scalar(GeoFn(build)));
}
