/*!
 * What `system.column_catalog` says of a column's type in its `information_schema` columns:
 * `character_octet_length`, `numeric_precision`, `numeric_precision_radix`,
 * `numeric_scale`, and `datetime_precision`. Each looks through `Nullable` (but not `LowCardinality`) and is `NULL`
 * for a type it does not describe.
 */

use coordinator_types::DataType;

/**
 * The facts of one type, `None` where the engine shows `NULL`.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::TypeFacts;
 * use coordinator_types::DataType;
 *
 * let facts = TypeFacts::of(&DataType::from_name("Nullable(Decimal(10, 2))").unwrap());
 * assert_eq!((facts.numeric_precision, facts.numeric_precision_radix, facts.numeric_scale), (Some(10), Some(10), Some(2)));
 * assert_eq!(TypeFacts::of(&DataType::UInt8).numeric_precision, Some(8));
 * assert_eq!(TypeFacts::of(&DataType::FixedString(4)).character_octet_length, Some(4));
 * assert_eq!(TypeFacts::of(&DataType::Date).datetime_precision, Some(0));
 * ```
 */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypeFacts {
    /** The bytes of a `FixedString(N)`: `N`. */
    pub character_octet_length: Option<u64>,
    /** The bits of an integer (`Bool` is 8), the precision of a `Decimal`. */
    pub numeric_precision: Option<u64>,
    /** 2 for an integer, 10 for a `Decimal`. */
    pub numeric_precision_radix: Option<u64>,
    /** 0 for an integer, the scale of a `Decimal`. */
    pub numeric_scale: Option<u64>,
    /** 0 for `Date`, `Date32`, and `DateTime`; the precision of a `DateTime64`. */
    pub datetime_precision: Option<u64>,
}

impl TypeFacts {
    /** The facts of `ty`. */
    pub fn of(ty: &DataType) -> TypeFacts {
        let ty = match ty {
            DataType::Nullable(inner) => inner.as_ref(),
            other => other,
        };
        let integer_bits = match ty {
            DataType::Bool | DataType::UInt8 | DataType::Int8 => Some(8),
            DataType::UInt16 | DataType::Int16 => Some(16),
            DataType::UInt32 | DataType::Int32 => Some(32),
            DataType::UInt64 | DataType::Int64 => Some(64),
            DataType::UInt128 | DataType::Int128 => Some(128),
            DataType::UInt256 | DataType::Int256 => Some(256),
            _ => None,
        };
        let mut facts = TypeFacts::default();
        if let Some(bits) = integer_bits {
            facts.numeric_precision = Some(bits);
            facts.numeric_precision_radix = Some(2);
            facts.numeric_scale = Some(0);
        }
        match ty {
            DataType::Decimal { precision, scale } => {
                facts.numeric_precision = Some(u64::from(*precision));
                facts.numeric_precision_radix = Some(10);
                facts.numeric_scale = Some(u64::from(*scale));
            }
            DataType::FixedString(n) => facts.character_octet_length = Some(u64::from(*n)),
            DataType::Date | DataType::Date32 | DataType::DateTime(_) => {
                facts.datetime_precision = Some(0)
            }
            DataType::DateTime64(precision, _) => {
                facts.datetime_precision = Some(u64::from(*precision))
            }
            _ => {}
        }
        facts
    }
}
