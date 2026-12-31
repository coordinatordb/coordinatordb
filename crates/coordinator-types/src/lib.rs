/*!
 * Shared value vocabulary and semantics for the engine: the type system, the values of
 * its types, the error type, and the value semantics every other crate builds on. It
 * stays free of the engine; its only external dependency captures native stacks for
 * the process-local diagnostics behind `system.errors`.
 *
 * Every value has a [`DataType`]. A [`Value`] is a value of one, in the
 * physical representation its type uses; the type travels next to it (a column's type,
 * an expression's static type, [`QueryResult::types`]) and decides its text, its
 * conversions, and its order.
 *
 * This root is a thin re-export hub; the real code lives in the submodules:
 *
 * - `value` — [`Value`], [`Row`], [`QueryResult`].
 * - `error_code` — the permanent [`ErrorCode`] registry and its [`ErrorCategory`].
 * - `error` — permanent-code errors and named CHECK constraint diagnostics.
 * - `collation` — bytewise text comparison and its bound comparison type.
 * - `database_id` — stable database identities, UUID generation and store paths.
 * - `datatype` — [`DataType`]: parsing and printing type names, column checks, least
 *   supertypes, operator result types, and default values.
 * - `num` — the 256-bit integers [`U256`] and [`I256`], `Decimal` and float text,
 *   `Float16`, and `BFloat16`.
 * - [`time`] — calendar arithmetic, the [`time::TimeZone`] registry, and the text of the
 *   temporal types.
 * - `text` — the text of a [`Value`] of any type: [`write_text`] and [`read_text`].
 * - `convert` — conversions between types, planned once by [`Caster`] for a
 *   [`CastMode`] and run per value.
 * - `order` — the order of each type's values: [`compare_values`] and [`SortOrder`].
 * - `subcolumn` — the subcolumns named after a dot ([`Subcolumn`]): `.null`, `.size0`,
 *   `.keys`, tuple elements, `Variant` and `Dynamic` members, and JSON paths.
 *
 * # Examples
 *
 * A type parsed from its name, a value read from text, converted, written back, and
 * sorted:
 *
 * ```
 * use coordinator_types::{read_text, write_text, CastMode, Caster, DataType, SortOrder, TextStyle, Value};
 *
 * let decimal = DataType::from_name("Decimal(9, 2)").unwrap();
 * let value = read_text(&decimal, b"-12.5").unwrap();
 * assert_eq!(value, Value::Int64(-1250));
 *
 * let to_int = Caster::new(&decimal, &DataType::Int8, CastMode::Cast).unwrap();
 * assert_eq!(to_int.cast(value.clone()).unwrap(), Value::Int64(-12));
 *
 * let mut text = Vec::new();
 * write_text(&decimal, &value, TextStyle::Plain, &mut text);
 * assert_eq!(text, b"-12.5");
 *
 * let mut values = vec![Value::Int64(300), value, Value::Int64(0)];
 * values.sort_by(|a, b| SortOrder::ASC.compare(&decimal, a, b));
 * assert_eq!(values, [Value::Int64(-1250), Value::Int64(0), Value::Int64(300)]);
 * ```
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod access;
mod bitmap;
mod collation;
mod convert;
mod database_id;
mod datatype;
mod error;
mod error_code;
mod error_stats;
mod num;
mod ops;
mod order;
mod params;
mod regex;
mod search;
mod subcolumn;
mod text;
pub mod time;
mod value;
mod vector;
mod version;

pub use access::{
    ActiveRoleSet, ExecutionIdentity, GrantObjectKind, Privilege, RowPolicyDecision, RowPolicyOp,
    RowPolicyPhase,
};
pub use bitmap::{
    BitmapValue, MAX_BITMAP_BYTES, MAX_BITMAP_RANGE_LEN, MAX_BITMAP_TO_ARRAY, MAX_BITMAP_TO_STRING,
};
pub use database_id::{
    DatabaseId, DatabaseInfo, database_temp_dir, new_uuid, parse_uuid, playground_user_directory,
    table_data_path, uuid_text,
};

pub use search::{TextAnalyzer, TextIndexDef, reciprocal_rank};
pub use value::{QueryResult, Row, Value, value_bytes};
pub use vector::{
    VectorIndexDef, VectorMetric, VectorQuantization, vector_distance, vector_metric_uses_f32,
    vector_uses_f32,
};
pub use version::{
    CONTAINER_FORMAT_WINDOW, ClusterVersion, FormatVersionWindow, PART_META_FORMAT_WINDOW,
    WireCapabilities,
};

pub use error::{ConstraintKind, Error, Result};
pub use error_code::{ErrorCategory, ErrorCode};
pub use error_stats::{ErrorQueryContext, SystemError, error_snapshot, resolve_error_trace};

pub use collation::{
    Collation, TextCollator, collation_name, compare_bytes, compare_text, compare_with_sort_key,
    intern_collator, sort_key_bytes, write_sort_key,
};

pub use datatype::{
    AGGREGATE_SPELLINGS, AggregateParam, AggregateSignature, ArgType, ArithmeticOp, ComparisonOp,
    ConditionalOp, DEFAULT_DYNAMIC_PATHS, DEFAULT_DYNAMIC_TYPES, DEFAULT_SUBSECOND_PRECISION,
    DataType, DecimalWidth, DynamicResult, EnumDef, FunctionDefaults, GeoKind, IN_MATCH_NULLS,
    IntervalKind, JsonDef, LogicalOp, MAX_DECIMAL_PRECISION, MAX_DYNAMIC_PATHS, MAX_DYNAMIC_TYPES,
    MAX_FIXED_STRING_SIZE, MAX_QBIT_STRIDE_GROUPS, MAX_SUBSECOND_PRECISION, MAX_TYPE_DEPTH,
    MAX_VARIANT_MEMBERS, MapDef, QBitDef, Rule, SupertypeMode, TupleDef, UnaryOp, VariantDef,
    binary_result_type, canonical_aggregate_name, check_filter_type, comparison_result_type,
    conditional_result_type, extremum_result_type, flatten_nested_column, in_result_type,
    least_supertype, like_result_type, logical_result_type, most_subtype, null_check_result_type,
    split_nested_name, unary_result_type,
};

pub use value::JsonObject;

pub use convert::{CastMode, Caster, INSERT_NULL_DEFAULT};

pub use ops::{
    ArithKernel, ArithSource, CompareCollation, CompareKernel, CompareSource, Dispatch,
    KernelSource, LikeHaystack, LikeSource, LogicSource, UnaryKernel, UnarySource, and3, or3,
    truth, truth_value,
};

pub use order::{NullOrder, SortOrder, compare_values};
pub use params::{ParamValue, QueryParams, coerce_param_value, infer_value_type};

pub use regex::{Regex, RegexScratch};

pub use subcolumn::{JsonElement, Subcolumn, SubcolumnPart};

pub use text::{
    TextStyle, checked_unsigned, hex_pair, read_quoted_checked, read_text, read_text_checked,
    read_text_constant, read_text_or_null, read_uuid, short_unsigned, write_escaped,
    write_json_string, write_quoted, write_text,
};

pub use num::{
    DecimalPrefix, I256, ParseWideError, U256, bf16_from_f32, bf16_from_f64, bf16_to_f32,
    decimal_from_float, decimal_from_integer, decimal_to_f64, decimal_whole_part, f16_from_f32,
    f16_from_f64, f16_to_f32, f16_to_f64, fits_width, native_range, parse_decimal_text,
    parse_f32_text, parse_f64_text, pow10, read_decimal_prefix, rescale_decimal, round_to_bf16,
    round_to_f16, u128_from_limbs, u128_to_limbs, write_decimal_text, write_f32_text,
    write_f64_text,
};

pub use text::{
    JsonNode, JsonParseFail, dynamic_json, extract_json, json_array_length, json_container_length,
    json_node_text, json_valid, parse_json, write_json_node,
};
