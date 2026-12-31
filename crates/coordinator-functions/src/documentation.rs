/*! Embedded function documentation generated from the project catalog. */
/** Documentation shared by a function and, where native, its aliases. */
#[derive(Debug)]
pub struct FunctionDocumentation {
    pub description: &'static str,
    pub syntax: &'static str,
    pub arguments: &'static str,
    pub parameters: &'static str,
    pub returned_value: &'static str,
    pub examples: &'static str,
    pub introduced_in: &'static str,
    pub categories: &'static str,
    pub deterministic: Option<bool>,
    pub higher_order: Option<bool>,
}

/** Empty cells for functions without public documentation. */
#[allow(dead_code)]
pub static EMPTY_DOCUMENTATION: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

mod aggregate;
mod aggregate_stats;
mod array;
mod array_higher_order;
mod bitmap_bit;
mod conditional_null;
mod datetime;
mod geo;
mod hash_net_uuid;
mod json;
mod map_tuple;
mod math;
mod string;
mod system_other;
mod type_conversion_cast;
mod type_conversion_float_decimal;
mod type_conversion_signed;
mod type_conversion_temporal;
mod type_conversion_unsigned;
mod window;

pub use aggregate::*;
pub use aggregate_stats::*;
pub use array::*;
pub use array_higher_order::*;
pub use bitmap_bit::*;
pub use conditional_null::*;
pub use datetime::*;
pub use geo::*;
pub use hash_net_uuid::*;
pub use json::*;
pub use map_tuple::*;
pub use math::*;
pub use string::*;
pub use system_other::*;
pub use type_conversion_cast::*;
pub use type_conversion_float_decimal::*;
pub use type_conversion_signed::*;
pub use type_conversion_temporal::*;
pub use type_conversion_unsigned::*;
pub use window::*;
