/*! Shared computations over an array's values or the values produced by its lambda. */

use coordinator_types::{ArithKernel, Error, ErrorCode};
use coordinator_types::{
    ArithmeticOp, CastMode, Caster, Collation, DataType, NullOrder, Result, SortOrder, Value,
    compare_values, truth,
};

use crate::agg::sum::sum_result_type;
use crate::signature::illegal_argument;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnaryKind {
    Sort(bool),
    CumSum,
    Min(bool),
    Sum,
    Avg,
    Product,
    Count,
}

#[derive(Debug)]
pub(super) struct UnaryPlan {
    kind: UnaryKind,
    input: DataType,
    output: DataType,
    arithmetic: Option<ArithKernel>,
    caster: Option<Caster>,
    zero: Value,
    collation: Collation,
}

impl UnaryPlan {
    pub(super) fn new(
        name: &str,
        kind: UnaryKind,
        input: &DataType,
        collation: Collation,
    ) -> Result<UnaryPlan> {
        if matches!(
            kind,
            UnaryKind::Sum | UnaryKind::Avg | UnaryKind::Product | UnaryKind::CumSum
        ) && !(input.is_number() || input.is_decimal() || *input == DataType::Bool)
        {
            return Err(illegal_argument(name, 0, input));
        }
        let (arithmetic, caster, zero, summed) = match kind {
            UnaryKind::CumSum | UnaryKind::Sum => {
                let result = sum_result_type(name, input)?;
                let caster = Caster::new(input, &result, CastMode::Cast)?;
                let kernel = ArithKernel::new(ArithmeticOp::Plus, &result, &result)?.0;
                (
                    Some(kernel),
                    Some(caster),
                    result.default_value(),
                    Some(result),
                )
            }
            _ => (None, None, input.default_value(), None),
        };
        let output = match kind {
            UnaryKind::Sort(_) => DataType::array(input.clone()),
            UnaryKind::CumSum => DataType::array(summed.expect("sum result")),
            UnaryKind::Min(_) => input.clone(),
            UnaryKind::Sum => summed.expect("sum result"),
            UnaryKind::Avg | UnaryKind::Product => DataType::Float64,
            UnaryKind::Count => DataType::UInt32,
        };
        Ok(UnaryPlan {
            kind,
            input: input.clone(),
            output,
            arithmetic,
            caster,
            zero,
            collation,
        })
    }

    pub(super) fn output_type(&self) -> DataType {
        self.output.clone()
    }

    /** Sort original array elements by the keys computed for their positions. */
    pub(super) fn sort_with_keys(&self, values: &[Value], keys: Vec<Value>) -> Result<Value> {
        let UnaryKind::Sort(descending) = self.kind else {
            return Err(Error::internal("sort_with_keys requires a sort plan"));
        };
        debug_assert_eq!(values.len(), keys.len());
        let mut pairs = values.iter().cloned().zip(keys).collect::<Vec<_>>();
        pairs.sort_by(|(_, left), (_, right)| {
            SortOrder {
                descending,
                nulls_first: false,
                collation: self.collation,
            }
            .compare(&self.input, left, right)
        });
        Ok(Value::Array(
            pairs
                .into_iter()
                .map(|(value, _)| value)
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        ))
    }

    pub(super) fn eval(&self, values: &[Value]) -> Result<Value> {
        match self.kind {
            UnaryKind::Sort(descending) => {
                let mut out = values.to_vec();
                if matches!(
                    self.input,
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                ) {
                    out.sort_unstable_by_key(|v| v.as_u64().expect("unsigned array element"));
                    if descending {
                        out.reverse();
                    }
                    return Ok(Value::Array(out.into_boxed_slice()));
                }
                out.sort_by(|a, b| {
                    SortOrder {
                        descending,
                        nulls_first: false,
                        collation: self.collation,
                    }
                    .compare(&self.input, a, b)
                });
                Ok(Value::Array(out.into_boxed_slice()))
            }
            UnaryKind::CumSum => {
                let add = self
                    .arithmetic
                    .as_ref()
                    .expect("cumulative sum has arithmetic");
                let caster = self.caster.as_ref().expect("sum input caster");
                let mut sum = self.zero.clone();
                let mut out = Vec::with_capacity(values.len());
                for value in values {
                    sum = add.apply(&sum, &caster.cast(value.clone())?)?;
                    out.push(sum.clone());
                }
                Ok(Value::Array(out.into_boxed_slice()))
            }
            UnaryKind::Min(max) => {
                let mut out = self.input.default_value();
                let mut found = false;
                for value in values {
                    if value.is_null() {
                        continue;
                    }
                    if !found {
                        out = value.clone();
                        found = true;
                        continue;
                    }
                    let order = compare_values(
                        &self.input,
                        value,
                        &out,
                        NullOrder::Greatest,
                        self.collation,
                    );
                    if (max && order.is_gt()) || (!max && order.is_lt()) {
                        out = value.clone();
                    }
                }
                Ok(out)
            }
            UnaryKind::Sum => {
                let add = self.arithmetic.as_ref().expect("sum has arithmetic");
                let caster = self.caster.as_ref().expect("sum input caster");
                let mut sum = self.zero.clone();
                for value in values {
                    sum = add.apply(&sum, &caster.cast(value.clone())?)?;
                }
                Ok(sum)
            }
            UnaryKind::Avg => {
                if values.is_empty() {
                    return Ok(Value::Float64(0.0));
                }
                let mut sum = 0.0;
                for value in values {
                    sum += number(value);
                }
                Ok(Value::Float64(
                    sum / (values.len() as f64 * decimal_scale(&self.input)),
                ))
            }
            UnaryKind::Product => {
                if values.is_empty() {
                    return Ok(Value::Float64(0.0));
                }
                // Scale each decimal element before multiplying so long arrays do not overflow
                // both the product and 10^(scale * len) into Inf / Inf = NaN.
                let scale = decimal_scale(&self.input);
                let mut product = 1.0;
                for value in values {
                    product *= if scale == 1.0 {
                        number(value)
                    } else {
                        number(value) / scale
                    };
                }
                Ok(Value::Float64(product))
            }
            UnaryKind::Count => Ok(Value::UInt64(
                values
                    .iter()
                    .filter(|value| truth(value) == Some(true))
                    .count() as u64,
            )),
        }
    }
}

fn decimal_scale(ty: &DataType) -> f64 {
    match ty {
        DataType::Decimal { scale, .. } => 10_f64.powi(i32::from(*scale)),
        _ => 1.0,
    }
}

fn number(value: &Value) -> f64 {
    match value {
        Value::Float64(value) => *value,
        Value::UInt64(value) => *value as f64,
        Value::Int64(value) => *value as f64,
        value @ Value::UInt128(_) => value.as_u128().unwrap_or_default() as f64,
        value @ Value::Int128(_) => value.as_i128().unwrap_or_default() as f64,
        value @ Value::UInt256(_) => value
            .as_u256()
            .unwrap_or_default()
            .to_string()
            .parse()
            .unwrap_or(f64::NAN),
        value @ Value::Int256(_) => value
            .as_i256()
            .unwrap_or_default()
            .to_string()
            .parse()
            .unwrap_or(f64::NAN),
        _ => 0.0,
    }
}

pub(super) fn different_lengths(name: &str) -> Error {
    Error::new(
        ErrorCode::SizesOfArraysDontMatch,
        format!("arrays passed to {name} have different lengths"),
    )
}
