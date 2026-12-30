/*! Membership against a scalar tuple or array, with exact conversions to the subject type. */
use crate::builtin::{Body, Call, body, scalar_with};
use crate::{Arity, FunctionRegistry};
use coordinator_types::{
    ArgType, CastMode, Caster, DataType, FunctionDefaults, NullOrder, Result, Value,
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
fn build(negated: bool, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let result = in_result_type(ArgType::column(&args[0]))?;
    let subject = args[0].base().clone();
    if subject == DataType::Nothing {
        return Ok((body(|_| Ok(Value::Null)), result));
    }
    let collation = call.collation;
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
        .map(|ty| Caster::new(ty.base(), &subject, mode))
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
                    && compare_values(&subject, &args[0], &value, NullOrder::Greatest, collation)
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

#[cfg(test)]
mod tests {
    use coordinator_types::{ArgType, DataType, Value};

    use crate::FunctionRegistry;
    use crate::testing::{Ctx, call, column};

    #[test]
    fn null_subject_returns_null_for_array_and_tuple_sets() {
        let arr = column(
            "Array(UInt8)",
            Value::Array(Box::new([Value::UInt64(1), Value::UInt64(2)])),
        );
        let (val, ty) = call("is_in", &[column("Nullable(Nothing)", Value::Null), arr]).unwrap();
        assert_eq!(ty, DataType::from_name("Nullable(Nothing)").unwrap());
        assert_eq!(val, Value::Null);

        let tup = column(
            "Tuple(UInt8, UInt8)",
            Value::Tuple(Box::new([Value::UInt64(1), Value::UInt64(2)])),
        );
        let (val, ty) = call(
            "is_not_in",
            &[column("Nullable(Nothing)", Value::Null), tup],
        )
        .unwrap();
        assert_eq!(ty, DataType::from_name("Nullable(Nothing)").unwrap());
        assert_eq!(val, Value::Null);
    }

    #[test]
    fn membership_honors_call_collation() {
        let reg = FunctionRegistry::builtins();
        let ci = coordinator_collation::intern("en-u-ks-level1").unwrap();
        let subject_ty = DataType::String;
        let arr_ty = DataType::array(DataType::String);

        let is_in = reg.resolve_scalar("is_in", 2).unwrap();
        let bound = is_in
            .bind(
                "is_in",
                &[ArgType::column(&subject_ty), ArgType::column(&arr_ty)],
                ci,
            )
            .unwrap();
        let mut ctx = Ctx::default();
        let res = bound
            .kernel
            .call(
                &[
                    Value::string("hello"),
                    Value::Array(Box::new([Value::string("WORLD"), Value::string("HELLO")])),
                ],
                &mut ctx,
            )
            .unwrap();
        assert_eq!(res, Value::UInt64(1));

        let is_not_in = reg.resolve_scalar("is_not_in", 2).unwrap();
        let bound = is_not_in
            .bind(
                "is_not_in",
                &[ArgType::column(&subject_ty), ArgType::column(&arr_ty)],
                ci,
            )
            .unwrap();
        let res = bound
            .kernel
            .call(
                &[
                    Value::string("hello"),
                    Value::Array(Box::new([Value::string("HELLO")])),
                ],
                &mut ctx,
            )
            .unwrap();
        assert_eq!(res, Value::UInt64(0));
    }
}
