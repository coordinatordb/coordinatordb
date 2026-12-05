/*! Membership against a scalar tuple or array, with exact conversions to the subject type. */
use crate::builtin::{Body, Call, body, scalar_with};
use crate::{Arity, FunctionRegistry};
use coordinator_types::{
    ArgType, CastMode, Caster, Collation, DataType, FunctionDefaults, NullOrder, Result, Value,
    compare_values, in_result_type,
};

pub(crate) fn register(registry: &mut FunctionRegistry) {
    registry.add_scalar(
        "is_in",
        Arity::Exact(2),
        scalar_with(defaults, |c, a| build(false, c, a)),
    );
    registry.add_scalar(
        "is_not_in",
        Arity::Exact(2),
        scalar_with(defaults, |c, a| build(true, c, a)),
    );
}
fn defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::none()
}
fn build(negated: bool, _: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let result = in_result_type(ArgType::column(&args[0]))?;
    let subject = args[0].base().clone();
    let mode = if subject.can_be_inside_nullable() {
        CastMode::AccurateOrNull
    } else {
        CastMode::Accurate
    };
    let element_types = match args[1].base() {
        DataType::Tuple(tuple) => tuple.elements.to_vec(),
        DataType::Array(inner) => vec![(**inner).clone()],
        other => vec![other.clone()],
    };
    let casters = element_types
        .iter()
        .map(|ty| Caster::new(ty.remove_nullable(), &subject, mode))
        .collect::<Result<Vec<_>>>()?;
    Ok((
        body(move |args| {
            if args[0].is_null() {
                return Ok(Value::Null);
            }
            let values = match &args[1] {
                Value::Array(values) | Value::Tuple(values) => values.as_ref(),
                value => std::slice::from_ref(value),
            };
            let mut found = false;
            for (index, value) in values.iter().enumerate() {
                if value.is_null() {
                    continue;
                }
                let caster = &casters[if casters.len() == 1 { 0 } else { index }];
                let value = caster.cast(value.clone())?;
                if !value.is_null()
                    && compare_values(
                        &subject,
                        &args[0],
                        &value,
                        NullOrder::Greatest,
                        Collation::Binary,
                    )
                    .is_eq()
                {
                    found = true;
                    break;
                }
            }
            Ok(Value::UInt64(u64::from(found != negated)))
        }),
        result,
    ))
}
