/*!
 * The static data type of every column and expression: [`DataType`] and its native
 * type families.
 *
 * A `DataType` is a small value (16 bytes): scalar families are plain variants, and
 * the parameters of composite families live behind an `Arc`, so cloning a type is at
 * most one reference-count increment. Two types are equal exactly when their
 * canonical names are equal.
 *
 * The submodules hold the type's behavior:
 *
 * - `default` — [`DataType::default_value`], the value a type defaults to.
 * - `parse` — [`DataType::from_name`], the type-name grammar with every SQL alias.
 * - `print` — `Display`, the canonical name (`Decimal(9, 2)`, `DateTime64(3, 'UTC')`).
 * - `validate` — the checks a column type gets on top of parsing.
 * - `supertype` — common supertypes and subtypes of several types.
 * - `function` — [`FunctionDefaults`], what wrapper argument types do to a function's
 *   result type.
 * - `result_type` — the result types of arithmetic and bitwise operators.
 * - `logic` — the result types of comparisons, logical functions, `LIKE`, `IS NULL`,
 *   and the conditionals (`if`, `CASE`, `coalesce`, ...).
 * - `extremum` — the result types of `greatest` and `least`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::DataType;
 *
 * let t = DataType::from_name("Nullable(DECIMAL(10, 2))").unwrap();
 * assert_eq!(t.to_string(), "Nullable(Decimal(10, 2))");
 * assert!(t.is_nullable());
 * assert_eq!(t.remove_nullable(), &DataType::Decimal { precision: 10, scale: 2 });
 * ```
 */

mod default;
mod extremum;
mod function;
mod logic;
mod parse;
mod print;
mod result_type;
mod supertype;
mod validate;

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::time::TimeZone;
use crate::{Error, ErrorCode, Regex, Result, Value};

pub use extremum::extremum_result_type;
pub(crate) use function::domain_storage;
pub use function::{ArgType, DynamicResult, FunctionDefaults, Rule};
pub use logic::{
    ComparisonOp, ConditionalOp, IN_MATCH_NULLS, LogicalOp, check_filter_type,
    comparison_result_type, conditional_result_type, in_result_type, like_result_type,
    logical_result_type, null_check_result_type,
};
pub(crate) use logic::{comparison, like, like_name, logical, logical_defaults};
pub(crate) use parse::is_path_prefix;
pub use parse::{AGGREGATE_SPELLINGS, canonical_aggregate_name};
pub use result_type::{ArithmeticOp, UnaryOp, binary_result_type, unary_result_type};
pub(crate) use result_type::{binary, is_number, is_temporal, is_tuple, operand, unary};
pub use supertype::{SupertypeMode, least_supertype, most_subtype};
pub use validate::{flatten_nested_column, split_nested_name};

/** The largest `Decimal` precision (`Decimal256`). */
pub const MAX_DECIMAL_PRECISION: u8 = 76;
/** The largest `FixedString(N)`. */
pub const MAX_FIXED_STRING_SIZE: u32 = 0xFF_FFFF;
/** The largest number of members of a `Variant` (discriminator 255 means NULL). */
pub const MAX_VARIANT_MEMBERS: usize = 255;
/** The largest `max_types` of `Dynamic` and `max_dynamic_types` of `JSON`. */
pub const MAX_DYNAMIC_TYPES: u8 = 254;
/** `Dynamic`'s `max_types` and `JSON`'s `max_dynamic_types` when not given. */
pub const DEFAULT_DYNAMIC_TYPES: u8 = 32;
/** The largest `max_dynamic_paths` of `JSON`. */
pub const MAX_DYNAMIC_PATHS: u32 = 10_000;
/** `JSON`'s `max_dynamic_paths` when not given. */
pub const DEFAULT_DYNAMIC_PATHS: u32 = 1024;
/** The largest number of stride groups of a `QBit`. */
pub const MAX_QBIT_STRIDE_GROUPS: u32 = 1024;
/** The precision `DateTime64` and `Time64` get when declared without one. */
pub const DEFAULT_SUBSECOND_PRECISION: u8 = 3;
/** The largest precision of `DateTime64` and `Time64` (nanoseconds). */
pub const MAX_SUBSECOND_PRECISION: u8 = 9;
/**
 * The deepest type a value may have, counting the type and each level of type
 * arguments under it, and so the deepest value. A JSON text nests arrays up to 1000
 * levels, and the type inferred for the innermost element adds two levels
 * (`Nullable(Int64)`); a SQL-declared type name nests at most 256. The decoders of stored types,
 * values, and keys refuse anything deeper as corrupt, so nothing the engine writes may
 * be deeper.
 */
pub const MAX_TYPE_DEPTH: usize = 1024;

/**
 * The precision `p` of the subsecond type `family` (`DateTime64` or `Time64`).
 *
 * # Errors
 *
 * `INVALID_TYPE_DEFINITION` when `p` is past [`MAX_SUBSECOND_PRECISION`].
 */
fn subsecond_precision(p: u64, family: &str) -> Result<u8> {
    if p > MAX_SUBSECOND_PRECISION as u64 {
        return Err(Error::new(
            ErrorCode::InvalidTypeDefinition,
            format!(
                "Scale {p} is too large for {family}. Maximum is up to nanoseconds ({MAX_SUBSECOND_PRECISION})"
            ),
        ));
    }
    Ok(p as u8)
}

/**
 * A data type. See the module documentation for the families and their parameters.
 *
 * The variants mirror the engine's families one to one, with two groupings:
 * `Decimal` covers `Decimal32/64/128/256` (the width follows from the precision), and
 * `Geo` covers the geometry domains. `DateTime` and `DateTime64` carry an optional
 * time zone; without one they use the session zone, UTC.
 */
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum DataType {
    Nothing,
    Bool,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    UInt256,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    Int256,
    Float16,
    BFloat16,
    Float32,
    Float64,
    /** `Decimal(P, S)`: 1 <= P <= 76, 0 <= S <= P. */
    Decimal {
        precision: u8,
        scale: u8,
    },
    String,
    /** `FixedString(N)`: exactly N bytes, 1 <= N <= [`MAX_FIXED_STRING_SIZE`]. */
    FixedString(u32),
    Date,
    Date32,
    DateTime(Option<TimeZone>),
    /** `DateTime64(P[, tz])`: ticks of 10^-P seconds, 0 <= P <= 9. */
    DateTime64(u8, Option<TimeZone>),
    Time,
    /** `Time64(P)`: ticks of 10^-P seconds, 0 <= P <= 9. */
    Time64(u8),
    Uuid,
    IPv4,
    IPv6,
    Enum8(Arc<EnumDef>),
    Enum16(Arc<EnumDef>),
    Interval(IntervalKind),
    Nullable(Arc<DataType>),
    LowCardinality(Arc<DataType>),
    Array(Arc<DataType>),
    Tuple(Arc<TupleDef>),
    Map(Arc<MapDef>),
    Variant(Arc<VariantDef>),
    /** `Dynamic(max_types=N)`, 0 <= N <= 254. */
    Dynamic {
        max_types: u8,
    },
    Json(Arc<JsonDef>),
    AggregateFunction(Arc<AggregateSignature>),
    /** `SimpleAggregateFunction(f, T)`: a `T` whose values are merged with `f`. */
    SimpleAggregateFunction(Arc<AggregateSignature>),
    QBit(Arc<QBitDef>),
    /** `Nested(name T, ...)`: an array of tuples, flattened into columns in a table. */
    Nested(Arc<TupleDef>),
    Geo(GeoKind),
    /** 64-bit Roaring bitmap set of unsigned 64-bit integers. */
    Bitmap,
}

const _: () = assert!(std::mem::size_of::<DataType>() == 16);

/** The unit of an `Interval` type. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum IntervalKind {
    Nanosecond,
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl IntervalKind {
    /** Every kind, finest first. */
    pub const ALL: [IntervalKind; 11] = [
        IntervalKind::Nanosecond,
        IntervalKind::Microsecond,
        IntervalKind::Millisecond,
        IntervalKind::Second,
        IntervalKind::Minute,
        IntervalKind::Hour,
        IntervalKind::Day,
        IntervalKind::Week,
        IntervalKind::Month,
        IntervalKind::Quarter,
        IntervalKind::Year,
    ];

    /** The unit's name as in `IntervalDay` and `INTERVAL 1 DAY`: `Day`. */
    pub fn name(self) -> &'static str {
        match self {
            IntervalKind::Nanosecond => "Nanosecond",
            IntervalKind::Microsecond => "Microsecond",
            IntervalKind::Millisecond => "Millisecond",
            IntervalKind::Second => "Second",
            IntervalKind::Minute => "Minute",
            IntervalKind::Hour => "Hour",
            IntervalKind::Day => "Day",
            IntervalKind::Week => "Week",
            IntervalKind::Month => "Month",
            IntervalKind::Quarter => "Quarter",
            IntervalKind::Year => "Year",
        }
    }

    /**
     * The length of one unit in nanoseconds for the fixed-length kinds (`Week` and
     * finer); `None` for `Month`, `Quarter`, and `Year`, whose length varies.
     */
    pub fn fixed_nanoseconds(self) -> Option<i64> {
        Some(match self {
            IntervalKind::Nanosecond => 1,
            IntervalKind::Microsecond => 1_000,
            IntervalKind::Millisecond => 1_000_000,
            IntervalKind::Second => 1_000_000_000,
            IntervalKind::Minute => 60_000_000_000,
            IntervalKind::Hour => 3_600_000_000_000,
            IntervalKind::Day => 86_400_000_000_000,
            IntervalKind::Week => 604_800_000_000_000,
            _ => return None,
        })
    }

    /** The length of one unit in months for `Month`, `Quarter`, and `Year`. */
    pub fn months(self) -> Option<i64> {
        match self {
            IntervalKind::Month => Some(1),
            IntervalKind::Quarter => Some(3),
            IntervalKind::Year => Some(12),
            _ => None,
        }
    }

    /** The precision of a `DateTime64` that can hold this unit exactly: 9, 6, 3, or 0. */
    pub fn subsecond_precision(self) -> u8 {
        match self {
            IntervalKind::Nanosecond => 9,
            IntervalKind::Microsecond => 6,
            IntervalKind::Millisecond => 3,
            _ => 0,
        }
    }
}

/** The geometry domains, each a named view of a tuple or array type. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GeoKind {
    /** `Tuple(Float64, Float64)`. */
    Point,
    /** `Array(Point)`, closed. */
    Ring,
    /** `Array(Point)`, open. */
    LineString,
    /** `Array(LineString)`. */
    MultiLineString,
    /** `Array(Ring)`: the outer ring, then the holes. */
    Polygon,
    /** `Array(Polygon)`. */
    MultiPolygon,
    /** `Array(Point)`. */
    MultiPoint,
    /** A `Variant` of all the others, in the fixed order of [`GeoKind::GEOMETRY_MEMBERS`]. */
    Geometry,
}

impl GeoKind {
    /**
     * The members of `Geometry` in discriminator order. The order is the engine's
     * persisted one (new kinds were appended), not the sorted order of an ordinary
     * `Variant`.
     */
    pub const GEOMETRY_MEMBERS: [GeoKind; 7] = [
        GeoKind::LineString,
        GeoKind::MultiLineString,
        GeoKind::MultiPolygon,
        GeoKind::Point,
        GeoKind::Polygon,
        GeoKind::Ring,
        GeoKind::MultiPoint,
    ];

    /** The family name: `Point`, `Ring`, .... */
    pub fn name(self) -> &'static str {
        match self {
            GeoKind::Point => "Point",
            GeoKind::Ring => "Ring",
            GeoKind::LineString => "LineString",
            GeoKind::MultiLineString => "MultiLineString",
            GeoKind::Polygon => "Polygon",
            GeoKind::MultiPolygon => "MultiPolygon",
            GeoKind::MultiPoint => "MultiPoint",
            GeoKind::Geometry => "Geometry",
        }
    }

    /**
     * The kind of the elements of an array kind: `Point` for `Ring`, `LineString`, and
     * `MultiPoint`, `LineString` for `MultiLineString`, `Ring` for `Polygon`, and
     * `Polygon` for `MultiPolygon`. `None` for `Point` (a tuple) and `Geometry` (a
     * variant).
     *
     * # Examples
     *
     * ```
     * use coordinator_types::GeoKind;
     *
     * assert_eq!(GeoKind::MultiPolygon.part(), Some(GeoKind::Polygon));
     * assert_eq!(GeoKind::Point.part(), None);
     * ```
     */
    pub fn part(self) -> Option<GeoKind> {
        match self {
            GeoKind::Ring | GeoKind::LineString | GeoKind::MultiPoint => Some(GeoKind::Point),
            GeoKind::MultiLineString => Some(GeoKind::LineString),
            GeoKind::Polygon => Some(GeoKind::Ring),
            GeoKind::MultiPolygon => Some(GeoKind::Polygon),
            GeoKind::Point | GeoKind::Geometry => None,
        }
    }

    /** The type this domain is a view of: `Point` is `Tuple(Float64, Float64)`, `Ring` is `Array(Point)`, .... */
    pub fn storage_type(self) -> DataType {
        match self {
            GeoKind::Point => DataType::Tuple(Arc::new(TupleDef {
                elements: Box::new([DataType::Float64, DataType::Float64]),
                names: None,
            })),
            GeoKind::Geometry => DataType::Variant(Arc::new(VariantDef {
                members: GeoKind::GEOMETRY_MEMBERS
                    .iter()
                    .map(|&k| DataType::Geo(k))
                    .collect(),
            })),
            array => DataType::array(DataType::Geo(
                array.part().expect("every other kind is an array"),
            )),
        }
    }
}

/**
 * The elements of an `Enum8` or `Enum16`: unique names with unique values, kept in
 * value order (the order the type prints in and compares by).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::EnumDef;
 *
 * let def = EnumDef::new(vec![("b".into(), 2), ("a".into(), 1)]).unwrap();
 * assert_eq!(def.value_of("b"), Some(2));
 * assert_eq!(def.name_of(1), Some("a"));
 * assert_eq!(def.items()[0].0.as_ref(), "a");
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EnumDef {
    items: Box<[(Box<str>, i16)]>,
    /** Indexes into `items` in name order, for [`EnumDef::value_of`]. */
    by_name: Box<[u32]>,
}

impl EnumDef {
    /**
     * An enum of `items`, in any order.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when the list is empty or a name or a value repeats.
     */
    pub fn new(mut items: Vec<(Box<str>, i16)>) -> Result<EnumDef> {
        if items.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                "Enum data type cannot be empty",
            ));
        }
        items.sort_by_key(|item| item.1);
        if let Some(w) = items.windows(2).find(|w| w[0].1 == w[1].1) {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "duplicate value {} in Enum for elements '{}' and '{}'",
                    w[0].1, w[0].0, w[1].0
                ),
            ));
        }
        let mut by_name: Vec<u32> = (0..items.len() as u32).collect();
        by_name.sort_by(|&a, &b| items[a as usize].0.cmp(&items[b as usize].0));
        if let Some(w) = by_name
            .windows(2)
            .find(|w| items[w[0] as usize].0 == items[w[1] as usize].0)
        {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!("duplicate name '{}' in Enum", items[w[0] as usize].0),
            ));
        }
        Ok(EnumDef {
            items: items.into(),
            by_name: by_name.into(),
        })
    }

    /** The elements in value order. */
    pub fn items(&self) -> &[(Box<str>, i16)] {
        &self.items
    }

    /** The value of element `name`. */
    pub fn value_of(&self, name: &str) -> Option<i16> {
        self.by_name
            .binary_search_by(|&i| self.items[i as usize].0.as_ref().cmp(name))
            .ok()
            .map(|i| self.items[self.by_name[i] as usize].1)
    }

    /** The name of the element with `value`. */
    pub fn name_of(&self, value: i16) -> Option<&str> {
        self.items
            .binary_search_by_key(&value, |item| item.1)
            .ok()
            .map(|i| self.items[i].0.as_ref())
    }

    /** The smallest value, which is the type's default. */
    pub fn min_value(&self) -> i16 {
        self.items[0].1
    }

    /** True when every value fits `Int8`, so the enum can be an `Enum8`. */
    pub fn fits_enum8(&self) -> bool {
        self.items[0].1 >= i8::MIN as i16 && self.items[self.items.len() - 1].1 <= i8::MAX as i16
    }
}

/** The elements of a `Tuple` or `Nested`, with names when the tuple is named. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TupleDef {
    /** The element types. */
    pub elements: Box<[DataType]>,
    /** The element names, one per element, or `None` for an unnamed tuple. */
    pub names: Option<Box<[Box<str>]>>,
}

impl TupleDef {
    /** The name of element `i` (0-based): its declared name or its 1-based position. */
    pub fn element_name(&self, i: usize) -> String {
        match &self.names {
            Some(names) => names[i].to_string(),
            None => (i + 1).to_string(),
        }
    }

    /** The position of the element named `name`. */
    pub fn position(&self, name: &str) -> Option<usize> {
        self.names.as_ref()?.iter().position(|n| n.as_ref() == name)
    }
}

/** The key and value types of a `Map`. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MapDef {
    pub key: DataType,
    pub value: DataType,
}

/**
 * The members of a `Variant`. An ordinary variant keeps its members sorted by
 * canonical name, which fixes each member's discriminator; `Geometry`'s members keep
 * their persisted order instead.
 */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VariantDef {
    pub members: Box<[DataType]>,
}

impl VariantDef {
    /** The discriminator of member `t`. */
    pub fn discriminator(&self, t: &DataType) -> Option<u8> {
        self.members.iter().position(|m| m == t).map(|i| i as u8)
    }
}

/**
 * The declaration of a `JSON` type: limits on the dynamic part, the paths with
 * declared types (sorted by path), and the paths and patterns to skip (sorted, unique).
 * The patterns are compiled when the type is made, so a value is read without
 * compiling them again.
 */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JsonDef {
    pub max_dynamic_paths: u32,
    pub max_dynamic_types: u8,
    pub typed_paths: Box<[(Box<str>, DataType)]>,
    pub skip_paths: Box<[Box<str>]>,
    pub skip_regexps: Box<[Regex]>,
}

impl Default for JsonDef {
    fn default() -> JsonDef {
        JsonDef {
            max_dynamic_paths: DEFAULT_DYNAMIC_PATHS,
            max_dynamic_types: DEFAULT_DYNAMIC_TYPES,
            typed_paths: Box::new([]),
            skip_paths: Box::new([]),
            skip_regexps: Box::new([]),
        }
    }
}

/**
 * The signature of an aggregate function state type: the optional state version, the
 * function name with its parameters (`quantiles(0.5, 0.9)`), and the argument types.
 *
 * The name is not checked here: whether the function exists and accepts the arguments
 * is the function registry's business, which validates a parsed signature before a
 * column or a cast uses it.
 */
#[derive(Debug, Clone)]
pub struct AggregateSignature {
    pub version: Option<u32>,
    pub function: Box<str>,
    pub params: Box<[AggregateParam]>,
    pub args: Box<[DataType]>,
}

impl PartialEq for AggregateSignature {
    fn eq(&self, other: &Self) -> bool {
        self.version.unwrap_or(0) == other.version.unwrap_or(0)
            && self.function == other.function
            && self.params == other.params
            && self.args == other.args
    }
}

impl Eq for AggregateSignature {}

impl Hash for AggregateSignature {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.version.unwrap_or(0).hash(state);
        self.function.hash(state);
        self.params.hash(state);
        self.args.hash(state);
    }
}

/** A literal parameter of an aggregate function: `0.5` in `quantile(0.5)`. */
#[derive(Debug, Clone)]
pub enum AggregateParam {
    UInt(u64),
    Int(i64),
    Float(f64),
    String(Box<str>),
    /** `true` or `false`, as in `quantile(true)`. */
    Bool(bool),
    /** `NULL`, for aggregates whose parameters accept a native default. */
    Null,
}

impl PartialEq for AggregateParam {
    fn eq(&self, other: &AggregateParam) -> bool {
        match (self, other) {
            (AggregateParam::UInt(a), AggregateParam::UInt(b)) => a == b,
            (AggregateParam::Int(a), AggregateParam::Int(b)) => a == b,
            (AggregateParam::Float(a), AggregateParam::Float(b)) => a.to_bits() == b.to_bits(),
            (AggregateParam::String(a), AggregateParam::String(b)) => a == b,
            (AggregateParam::Bool(a), AggregateParam::Bool(b)) => a == b,
            (AggregateParam::Null, AggregateParam::Null) => true,
            _ => false,
        }
    }
}

impl Eq for AggregateParam {}

impl Hash for AggregateParam {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            AggregateParam::UInt(v) => v.hash(state),
            AggregateParam::Int(v) => v.hash(state),
            AggregateParam::Float(v) => v.to_bits().hash(state),
            AggregateParam::String(v) => v.hash(state),
            AggregateParam::Bool(v) => v.hash(state),
            AggregateParam::Null => {}
        }
    }
}

/** The parameters of a `QBit`: the element type, the vector length, and the stride. */
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QBitDef {
    /** `Int8`, `Float16`, `BFloat16`, `Float32`, or `Float64`. */
    pub element: DataType,
    pub dimension: u32,
    /** Dimensions stored together; equal to `dimension` when the vector is not strided. */
    pub stride: u32,
}

impl QBitDef {
    /**
     * The number of bits of an element, which is the number of the vector's bit planes
     * (`v.1` to `v.N`): 8 for `Int8`, 16 for `Float16` and `BFloat16`, 32 for `Float32`,
     * 64 for `Float64`.
     */
    pub fn element_bits(&self) -> u32 {
        match self.element {
            DataType::Int8 => 8,
            DataType::Float16 | DataType::BFloat16 => 16,
            DataType::Float32 => 32,
            _ => 64,
        }
    }

    /**
     * The bit plane `plane` (1 to [`element_bits`](QBitDef::element_bits), from the
     * most significant bit) of the vector `elements`, as the engine reads the subcolumn
     * `v.<plane>` of a `QBit`: a `FixedString` of `ceil(dimension / 8)` bytes holding the
     * plane's bit of element `i` at bit `i` of a big-endian number.
     *
     * # Returns
     *
     * The plane's bytes; all zeros for a vector shorter than the dimension, past its end.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, QBitDef, Value};
     *
     * let def = QBitDef { element: DataType::Float32, dimension: 4, stride: 4 };
     * let v: Vec<Value> = [1.0, 2.0, 3.0, 4.0].into_iter().map(Value::Float64).collect();
     * // Bit 30 of 1.0, 2.0, 3.0, 4.0 is 0, 1, 1, 1.
     * assert_eq!(&*def.bit_plane(&v, 2), &[0x0E]);
     * assert_eq!(&*def.bit_plane(&v, 1), &[0x00]);
     * ```
     */
    pub fn bit_plane(&self, elements: &[Value], plane: u32) -> Box<[u8]> {
        let bits = self.element_bits();
        let shift = bits - plane;
        let width = (self.dimension as usize).div_ceil(8);
        let mut out = vec![0u8; width].into_boxed_slice();
        for (i, element) in elements.iter().take(self.dimension as usize).enumerate() {
            let pattern = match (&self.element, element) {
                (DataType::Int8, Value::Int64(x)) => u64::from(*x as i8 as u8),
                (DataType::Float16, Value::Float64(x)) => u64::from(crate::num::f16_from_f64(*x)),
                (DataType::BFloat16, Value::Float64(x)) => u64::from(crate::num::bf16_from_f64(*x)),
                (DataType::Float32, Value::Float64(x)) => u64::from((*x as f32).to_bits()),
                (_, Value::Float64(x)) => x.to_bits(),
                _ => 0,
            };
            if pattern >> shift & 1 == 1 {
                out[width - 1 - i / 8] |= 1 << (i % 8);
            }
        }
        out
    }
}

/** The storage width of a `Decimal`, which follows from its precision. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DecimalWidth {
    /** Precision 1..=9, a 32-bit integer. */
    W32,
    /** Precision 10..=18, a 64-bit integer. */
    W64,
    /** Precision 19..=38, a 128-bit integer. */
    W128,
    /** Precision 39..=76, a 256-bit integer. */
    W256,
}

impl DecimalWidth {
    /** The width of a decimal of `precision` digits. */
    pub fn of_precision(precision: u8) -> DecimalWidth {
        match precision {
            0..=9 => DecimalWidth::W32,
            10..=18 => DecimalWidth::W64,
            19..=38 => DecimalWidth::W128,
            _ => DecimalWidth::W256,
        }
    }

    /** The largest precision of this width: 9, 18, 38, or 76. */
    pub fn max_precision(self) -> u8 {
        match self {
            DecimalWidth::W32 => 9,
            DecimalWidth::W64 => 18,
            DecimalWidth::W128 => 38,
            DecimalWidth::W256 => 76,
        }
    }
}

impl DataType {
    /** `Array(element)`. */
    pub fn array(element: DataType) -> DataType {
        DataType::Array(Arc::new(element))
    }

    /**
     * `Nullable(inner)`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when `inner` cannot be inside `Nullable`
     * (see [`DataType::can_be_inside_nullable`]).
     */
    pub fn nullable(inner: DataType) -> Result<DataType> {
        if !inner.can_be_inside_nullable() {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!("Nested type {inner} cannot be inside Nullable type"),
            ));
        }
        Ok(DataType::Nullable(Arc::new(inner)))
    }

    /**
     * `LowCardinality(inner)`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when `inner` cannot be dictionary-encoded
     * (see [`DataType::can_be_inside_low_cardinality`]).
     */
    pub fn low_cardinality(inner: DataType) -> Result<DataType> {
        if !inner.can_be_inside_low_cardinality() {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "LowCardinality is supported only for numbers, strings, Date or DateTime, but got {inner}"
                ),
            ));
        }
        Ok(DataType::LowCardinality(Arc::new(inner)))
    }

    /**
     * `Decimal(precision, scale)`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` unless 1 <= precision <= 76 and scale <= precision.
     */
    pub fn decimal(precision: u64, scale: u64) -> Result<DataType> {
        if precision == 0 || precision > MAX_DECIMAL_PRECISION as u64 {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "precision {precision} is out of bounds (precision range: [1, {MAX_DECIMAL_PRECISION}])"
                ),
            ));
        }
        if scale > precision {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!("scale {scale} is out of bounds (max scale: {precision})"),
            ));
        }
        Ok(DataType::Decimal {
            precision: precision as u8,
            scale: scale as u8,
        })
    }

    /**
     * `FixedString(size)`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` unless 1 <= size <= [`MAX_FIXED_STRING_SIZE`].
     */
    pub fn fixed_string(size: u64) -> Result<DataType> {
        if size == 0 || size > MAX_FIXED_STRING_SIZE as u64 {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "FixedString size {size} is out of bounds (size range: [1, {MAX_FIXED_STRING_SIZE}])"
                ),
            ));
        }
        Ok(DataType::FixedString(size as u32))
    }

    /**
     * `DateTime64(precision, tz)`, in the session zone when `tz` is `None`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` unless precision <= [`MAX_SUBSECOND_PRECISION`].
     */
    pub fn date_time64(precision: u64, tz: Option<TimeZone>) -> Result<DataType> {
        Ok(DataType::DateTime64(
            subsecond_precision(precision, "DateTime64")?,
            tz,
        ))
    }

    /**
     * `Time64(precision)`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` unless precision <= [`MAX_SUBSECOND_PRECISION`].
     */
    pub fn time64(precision: u64) -> Result<DataType> {
        Ok(DataType::Time64(subsecond_precision(precision, "Time64")?))
    }

    /**
     * A `Tuple` of `elements`, named when `names` is given.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when the name count differs from the element count, or a
     * name is empty, `null`, or repeated.
     */
    pub fn tuple(elements: Vec<DataType>, names: Option<Vec<Box<str>>>) -> Result<DataType> {
        Ok(DataType::Tuple(Arc::new(tuple_def(elements, names)?)))
    }

    /**
     * `Map(key, value)`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when the key is `Nullable` or `LowCardinality(Nullable)`.
     */
    pub fn map(key: DataType, value: DataType) -> Result<DataType> {
        if key.remove_low_cardinality().is_nullable() {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!("Map cannot have a key of type {key}"),
            ));
        }
        Ok(DataType::Map(Arc::new(MapDef { key, value })))
    }

    /**
     * A `Variant` of `members`: `Nothing` members are dropped, duplicates removed, and the
     * rest sorted by canonical name.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when no member is left, there are more than 255, or a
     * member is `Nullable`, `LowCardinality(Nullable)`, `Variant`, or `Dynamic`.
     */
    pub fn variant(members: Vec<DataType>) -> Result<DataType> {
        let mut named: Vec<(String, DataType)> = Vec::with_capacity(members.len());
        for m in members {
            if m.remove_low_cardinality().is_nullable() {
                return Err(Error::new(
                    ErrorCode::InvalidTypeDefinition,
                    "Nullable/LowCardinality(Nullable) types are not allowed inside Variant type",
                ));
            }
            match m {
                DataType::Variant(_) | DataType::Geo(GeoKind::Geometry) => {
                    return Err(Error::new(
                        ErrorCode::InvalidTypeDefinition,
                        "Nested Variant types are not allowed",
                    ));
                }
                DataType::Dynamic { .. } => {
                    return Err(Error::new(
                        ErrorCode::InvalidTypeDefinition,
                        "Dynamic type is not allowed inside Variant type",
                    ));
                }
                DataType::Nothing => {}
                m => named.push((m.to_string(), m)),
            }
        }
        named.sort_by(|a, b| a.0.cmp(&b.0));
        named.dedup_by(|a, b| a.0 == b.0);
        if named.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                "Variant type should have at least one nested type",
            ));
        }
        if named.len() > MAX_VARIANT_MEMBERS {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "Variant type with more than {MAX_VARIANT_MEMBERS} nested types is not allowed"
                ),
            ));
        }
        Ok(DataType::Variant(Arc::new(VariantDef {
            members: named.into_iter().map(|(_, t)| t).collect(),
        })))
    }

    /**
     * `QBit(element, dimension[, stride])`.
     *
     * # Errors
     *
     * `INVALID_TYPE_DEFINITION` when the element is not `Int8`, `Float16`, `BFloat16`,
     * `Float32`, or `Float64`, the dimension is zero, or the stride does not divide the
     * dimension, is not a multiple of 8 while smaller than it, or makes more than 1024
     * groups.
     */
    pub fn qbit(element: DataType, dimension: u32, stride: Option<u32>) -> Result<DataType> {
        if !matches!(
            element,
            DataType::Int8
                | DataType::Float16
                | DataType::BFloat16
                | DataType::Float32
                | DataType::Float64
        ) {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "QBit data type only supports Int8, Float16, BFloat16, Float32, or Float64 as element type. Got: {element}"
                ),
            ));
        }
        if dimension == 0 {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                "QBit dimension must be a positive integer",
            ));
        }
        let stride = stride.unwrap_or(dimension);
        if stride == 0 || stride > dimension || !dimension.is_multiple_of(stride) {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "QBit stride must be a positive divisor of the dimension {dimension}. Got: {stride}"
                ),
            ));
        }
        if stride != dimension && !stride.is_multiple_of(8) {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "QBit stride must be a multiple of 8 when it is smaller than the dimension. Got: {stride}"
                ),
            ));
        }
        if dimension / stride > MAX_QBIT_STRIDE_GROUPS {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "QBit has too many stride groups: {} (the maximum is {MAX_QBIT_STRIDE_GROUPS})",
                    dimension / stride
                ),
            ));
        }
        Ok(DataType::QBit(Arc::new(QBitDef {
            element,
            dimension,
            stride,
        })))
    }

    /** True for `Nullable(T)`. */
    pub fn is_nullable(&self) -> bool {
        matches!(self, DataType::Nullable(_))
    }

    /**
     * True for `Nullable(Nothing)`, the type of the `NULL` literal, whose every value is
     * NULL.
     */
    pub fn is_only_null(&self) -> bool {
        matches!(self, DataType::Nullable(inner) if matches!(**inner, DataType::Nothing))
    }

    /** True for `Nullable(T)` and `LowCardinality(Nullable(T))`: the types whose values can be NULL as such. */
    pub fn is_nullable_or_lc_nullable(&self) -> bool {
        self.remove_low_cardinality().is_nullable()
    }

    /**
     * True when a value of this type can be NULL: `Nullable(T)`,
     * `LowCardinality(Nullable(T))`, and `Variant`, `Dynamic`, and the `Geometry` domain
     * over a variant, which hold NULL as a value of their own, together with a
     * `SimpleAggregateFunction` over such a type. A column of any other type stores its
     * type's default where a NULL is written.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::DataType;
     *
     * let t = |name: &str| DataType::from_name(name).unwrap();
     * assert!(t("Nullable(UInt8)").holds_null());
     * assert!(t("LowCardinality(Nullable(String))").holds_null());
     * assert!(t("Variant(String, UInt8)").holds_null());
     * assert!(!t("Array(Nullable(UInt8))").holds_null());
     * assert!(!t("String").holds_null());
     * ```
     */
    pub fn holds_null(&self) -> bool {
        match self {
            DataType::Nullable(_)
            | DataType::Variant(_)
            | DataType::Dynamic { .. }
            | DataType::Geo(GeoKind::Geometry) => true,
            DataType::LowCardinality(inner) => inner.is_nullable(),
            DataType::SimpleAggregateFunction(sig) => sig.args[0].holds_null(),
            _ => false,
        }
    }

    /** `T` for `Nullable(T)`, the type itself otherwise. */
    pub fn remove_nullable(&self) -> &DataType {
        match self {
            DataType::Nullable(inner) => inner,
            other => other,
        }
    }

    /** `T` for `LowCardinality(T)`, the type itself otherwise. */
    pub fn remove_low_cardinality(&self) -> &DataType {
        match self {
            DataType::LowCardinality(inner) => inner,
            other => other,
        }
    }

    /**
     * The type with every `LowCardinality` layer removed, at any depth:
     * `Array(String)` for `Array(LowCardinality(String))`. A function computing over full columns sees its
     * arguments so.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::DataType;
     *
     * let t = DataType::from_name("Map(LowCardinality(String), Array(LowCardinality(Nullable(String))))").unwrap();
     * assert_eq!(t.remove_low_cardinality_recursive().to_string(), "Map(String, Array(Nullable(String)))");
     * ```
     */
    pub fn remove_low_cardinality_recursive(&self) -> DataType {
        match self {
            DataType::LowCardinality(inner) => inner.remove_low_cardinality_recursive(),
            DataType::Nullable(inner) => {
                DataType::Nullable(Arc::new(inner.remove_low_cardinality_recursive()))
            }
            DataType::Array(inner) => DataType::array(inner.remove_low_cardinality_recursive()),
            DataType::Tuple(def) => DataType::Tuple(Arc::new(TupleDef {
                elements: def
                    .elements
                    .iter()
                    .map(DataType::remove_low_cardinality_recursive)
                    .collect(),
                names: def.names.clone(),
            })),
            DataType::Map(def) => DataType::Map(Arc::new(MapDef {
                key: def.key.remove_low_cardinality_recursive(),
                value: def.value.remove_low_cardinality_recursive(),
            })),
            t => t.clone(),
        }
    }

    /**
     * The value type behind `LowCardinality` and `Nullable`: `String` for
     * `LowCardinality(Nullable(String))`.
     */
    pub fn base(&self) -> &DataType {
        self.remove_low_cardinality().remove_nullable()
    }

    /**
     * The type made able to hold NULL, following the engine's `makeNullable`: `T`
     * becomes `Nullable(T)`, `LowCardinality(T)` becomes `LowCardinality(Nullable(T))`,
     * and a type that cannot be inside `Nullable` (an array, a map, ...) is returned
     * unchanged.
     */
    pub fn make_nullable(&self) -> DataType {
        match self {
            DataType::Nullable(_) => self.clone(),
            DataType::LowCardinality(inner) if !inner.is_nullable() => {
                DataType::LowCardinality(Arc::new(DataType::Nullable(inner.clone())))
            }
            DataType::LowCardinality(_) => self.clone(),
            t if t.can_be_inside_nullable() => DataType::Nullable(Arc::new(t.clone())),
            t => t.clone(),
        }
    }

    /**
     * The type made able to hold NULL where it can be, following the engine's
     * `makeNullableOrLowCardinalityNullableSafe`: as [`DataType::make_nullable`], except
     * that a `Tuple` (and the `Point` domain over it) is returned unchanged, since
     * The engine's tuples are made `Nullable` only on request (`to_nullable`, `if`, a
     * `Nullable` array index). `variant_element` gives its member's type so.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::DataType;
     *
     * let t = |name: &str| DataType::from_name(name).unwrap();
     * assert_eq!(t("UInt8").make_nullable_safe().to_string(), "Nullable(UInt8)");
     * assert_eq!(t("Tuple(UInt8)").make_nullable_safe().to_string(), "Tuple(UInt8)");
     * assert_eq!(t("Tuple(UInt8)").make_nullable().to_string(), "Nullable(Tuple(UInt8))");
     * ```
     */
    pub fn make_nullable_safe(&self) -> DataType {
        match self {
            DataType::Tuple(_) | DataType::Geo(GeoKind::Point) => self.clone(),
            t => t.make_nullable(),
        }
    }

    /**
     * True when `Nullable(self)` is a valid type: every scalar family, `Tuple` and the
     * `Point` domain over it, `JSON`, `QBit`, and `SimpleAggregateFunction` over such a
     * type. Not arrays (or the domains over them), maps, `Nullable`, `LowCardinality`,
     * `Variant`, `Dynamic`, `AggregateFunction`, or `Nested`.
     */
    pub fn can_be_inside_nullable(&self) -> bool {
        match self {
            DataType::Nullable(_)
            | DataType::LowCardinality(_)
            | DataType::Array(_)
            | DataType::Map(_)
            | DataType::Variant(_)
            | DataType::Dynamic { .. }
            | DataType::AggregateFunction(_)
            | DataType::Nested(_) => false,
            DataType::Geo(kind) => *kind == GeoKind::Point,
            DataType::SimpleAggregateFunction(sig) => sig.args[0].can_be_inside_nullable(),
            _ => true,
        }
    }

    /**
     * True when `LowCardinality(self)` is a valid type: numbers, `Bool`, strings, the
     * dates, `DateTime`, `Time`, `UUID`, the IP types, intervals, `Nullable` of those,
     * and `SimpleAggregateFunction` over them. Not `Decimal`, `Enum`, `DateTime64`,
     * `Time64`, `Nothing`, or composite types. Whether the pairing is sensible is a
     * separate column-level check ([`DataType::validate_column`]).
     */
    pub fn can_be_inside_low_cardinality(&self) -> bool {
        match self {
            DataType::Nullable(inner) => {
                !matches!(**inner, DataType::Nothing) && inner.can_be_inside_low_cardinality()
            }
            DataType::SimpleAggregateFunction(sig) => sig.args[0].can_be_inside_low_cardinality(),
            t => {
                t.is_number()
                    || matches!(
                        t,
                        DataType::Bool
                            | DataType::String
                            | DataType::FixedString(_)
                            | DataType::Date
                            | DataType::Date32
                            | DataType::DateTime(_)
                            | DataType::Time
                            | DataType::Uuid
                            | DataType::IPv4
                            | DataType::IPv6
                            | DataType::Interval(_)
                    )
            }
        }
    }

    /** True for the integer families `UInt8`..`Int256` (not `Bool`). */
    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::UInt128
                | DataType::UInt256
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Int128
                | DataType::Int256
        )
    }

    /** True for the unsigned integer families. */
    pub fn is_unsigned_integer(&self) -> bool {
        matches!(
            self,
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::UInt128
                | DataType::UInt256
        )
    }

    /** True for `Float16`, `BFloat16`, `Float32`, and `Float64`. */
    pub fn is_float(&self) -> bool {
        matches!(
            self,
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
        )
    }

    /** True for `Decimal`. */
    pub fn is_decimal(&self) -> bool {
        matches!(self, DataType::Decimal { .. })
    }

    /** True for integers and floats (not `Bool` or `Decimal`), the engine's native numbers. */
    pub fn is_number(&self) -> bool {
        self.is_integer() || self.is_float()
    }

    /** True for `String` and `FixedString`. */
    pub fn is_string_or_fixed_string(&self) -> bool {
        matches!(self, DataType::String | DataType::FixedString(_))
    }

    /** True for `Enum8` and `Enum16`. */
    pub fn is_enum(&self) -> bool {
        matches!(self, DataType::Enum8(_) | DataType::Enum16(_))
    }

    /** True for `Date`, `Date32`, `DateTime`, and `DateTime64`. */
    pub fn is_date_or_date_time(&self) -> bool {
        matches!(
            self,
            DataType::Date | DataType::Date32 | DataType::DateTime(_) | DataType::DateTime64(..)
        )
    }

    /**
     * Whether a column of this type is right-aligned in a table of values: the
     * numbers, `Decimal`, `Interval`, and the dates and times, so their digits line up.
     * `Bool`, `Enum`, `UUID`, the IP types, strings and composites are left-aligned.
     * `Nullable`, `LowCardinality` and `SimpleAggregateFunction` align as the type they
     * wrap.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::DataType;
     *
     * let aligns = |t: &str| DataType::from_name(t).unwrap().aligns_right();
     * assert!(aligns("LowCardinality(Nullable(Float32))") && aligns("Date") && aligns("Decimal(9, 2)"));
     * assert!(!aligns("Bool") && !aligns("Array(UInt8)") && !aligns("UUID"));
     * ```
     */
    pub fn aligns_right(&self) -> bool {
        match self {
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => inner.aligns_right(),
            DataType::SimpleAggregateFunction(sig) => sig.args[0].aligns_right(),
            DataType::Decimal { .. }
            | DataType::Interval(_)
            | DataType::Time
            | DataType::Time64(_) => true,
            other => other.is_number() || other.is_date_or_date_time(),
        }
    }

    /** The size in bytes of an integer or float value; `None` for other families. */
    pub fn number_size(&self) -> Option<u8> {
        Some(match self {
            DataType::UInt8 | DataType::Int8 | DataType::Bool => 1,
            DataType::UInt16 | DataType::Int16 | DataType::Float16 | DataType::BFloat16 => 2,
            DataType::UInt32 | DataType::Int32 | DataType::Float32 => 4,
            DataType::UInt64 | DataType::Int64 | DataType::Float64 => 8,
            DataType::UInt128 | DataType::Int128 => 16,
            DataType::UInt256 | DataType::Int256 => 32,
            _ => return None,
        })
    }

    /** The width of a `Decimal`. */
    pub fn decimal_width(&self) -> Option<DecimalWidth> {
        match self {
            DataType::Decimal { precision, .. } => Some(DecimalWidth::of_precision(*precision)),
            _ => None,
        }
    }

    /**
     * The type a domain is a view of, which values are stored and computed as: the geo
     * domains' tuples and arrays, `SimpleAggregateFunction(f, T)`'s `T`, and `Nested`'s
     * `Array(Tuple(...))`. Other types are their own storage type.
     */
    pub fn storage_type(&self) -> DataType {
        match self {
            DataType::Geo(kind) => kind.storage_type(),
            DataType::SimpleAggregateFunction(sig) => sig.args[0].clone(),
            DataType::Nested(def) => DataType::array(DataType::Tuple(def.clone())),
            other => other.clone(),
        }
    }

    /** The family name as `toTypeName` begins it: `Nullable`, `Decimal`, `Point`, .... */
    pub fn family_name(&self) -> &'static str {
        match self {
            DataType::Nothing => "Nothing",
            DataType::Bool => "Bool",
            DataType::UInt8 => "UInt8",
            DataType::UInt16 => "UInt16",
            DataType::UInt32 => "UInt32",
            DataType::UInt64 => "UInt64",
            DataType::UInt128 => "UInt128",
            DataType::UInt256 => "UInt256",
            DataType::Int8 => "Int8",
            DataType::Int16 => "Int16",
            DataType::Int32 => "Int32",
            DataType::Int64 => "Int64",
            DataType::Int128 => "Int128",
            DataType::Int256 => "Int256",
            DataType::Float16 => "Float16",
            DataType::BFloat16 => "BFloat16",
            DataType::Float32 => "Float32",
            DataType::Float64 => "Float64",
            DataType::Decimal { .. } => "Decimal",
            DataType::String => "String",
            DataType::FixedString(_) => "FixedString",
            DataType::Date => "Date",
            DataType::Date32 => "Date32",
            DataType::DateTime(_) => "DateTime",
            DataType::DateTime64(..) => "DateTime64",
            DataType::Time => "Time",
            DataType::Time64(_) => "Time64",
            DataType::Uuid => "UUID",
            DataType::IPv4 => "IPv4",
            DataType::IPv6 => "IPv6",
            DataType::Enum8(_) => "Enum8",
            DataType::Enum16(_) => "Enum16",
            DataType::Interval(_) => "Interval",
            DataType::Nullable(_) => "Nullable",
            DataType::LowCardinality(_) => "LowCardinality",
            DataType::Array(_) => "Array",
            DataType::Tuple(_) => "Tuple",
            DataType::Map(_) => "Map",
            DataType::Variant(_) => "Variant",
            DataType::Dynamic { .. } => "Dynamic",
            DataType::Json(_) => "JSON",
            DataType::AggregateFunction(_) => "AggregateFunction",
            DataType::SimpleAggregateFunction(_) => "SimpleAggregateFunction",
            DataType::QBit(_) => "QBit",
            DataType::Nested(_) => "Nested",
            DataType::Geo(kind) => kind.name(),
            DataType::Bitmap => "Bitmap",
        }
    }

    /** Calls `f` on every type nested in this one, depth first, not on the type itself. */
    pub fn for_each_child(&self, f: &mut dyn FnMut(&DataType)) {
        let mut visit = |t: &DataType| {
            f(t);
            t.for_each_child(f);
        };
        match self {
            DataType::Nullable(t) | DataType::LowCardinality(t) | DataType::Array(t) => visit(t),
            DataType::Tuple(def) | DataType::Nested(def) => def.elements.iter().for_each(visit),
            DataType::Map(def) => {
                visit(&def.key);
                visit(&def.value);
            }
            DataType::Variant(def) => def.members.iter().for_each(visit),
            DataType::Json(def) => def.typed_paths.iter().for_each(|(_, t)| visit(t)),
            DataType::AggregateFunction(sig) | DataType::SimpleAggregateFunction(sig) => {
                sig.args.iter().for_each(visit)
            }
            DataType::QBit(def) => visit(&def.element),
            _ => {}
        }
    }

    /**
     * Whether the type is or holds, at any depth, an `AggregateFunction` or a
     * `SimpleAggregateFunction`: a type whose function the function registry must check
     * before a column or a conversion uses it.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::DataType;
     *
     * let names = |s: &str| DataType::from_name(s).unwrap().names_aggregate_function();
     * assert!(names("Array(AggregateFunction(sum, UInt64))"));
     * assert!(names("SimpleAggregateFunction(max, String)"));
     * assert!(!names("Tuple(UInt64, String)"));
     * ```
     */
    pub fn names_aggregate_function(&self) -> bool {
        let is = |t: &DataType| {
            matches!(
                t,
                DataType::AggregateFunction(_) | DataType::SimpleAggregateFunction(_)
            )
        };
        let mut found = is(self);
        self.for_each_child(&mut |t| found |= is(t));
        found
    }
}

/**
 * Build a [`TupleDef`], checking the names: as many as elements, none empty, none
 * `null` (reserved for the null-map subcolumn of a `Nullable` tuple), none repeated.
 */
pub(crate) fn tuple_def(elements: Vec<DataType>, names: Option<Vec<Box<str>>>) -> Result<TupleDef> {
    if let Some(names) = &names {
        if names.len() != elements.len() {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                "Names are specified not for all elements of Tuple type",
            ));
        }
        let mut seen = std::collections::HashSet::with_capacity(names.len());
        for name in names {
            if name.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidTypeDefinition,
                    "Names of tuple elements cannot be empty",
                ));
            }
            if name.as_ref() == "null" {
                return Err(Error::new(
                    ErrorCode::InvalidTypeDefinition,
                    "Tuple element name 'null' is reserved for the null map of a Nullable tuple",
                ));
            }
            if !seen.insert(name.as_ref()) {
                return Err(Error::new(
                    ErrorCode::InvalidTypeDefinition,
                    format!("Names of tuple elements must be unique. Duplicate name: {name}"),
                ));
            }
        }
    }
    Ok(TupleDef {
        elements: elements.into(),
        names: names.map(Into::into),
    })
}

impl fmt::Debug for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
