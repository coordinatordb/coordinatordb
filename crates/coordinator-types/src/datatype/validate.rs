/*!
 * The checks a type gets when it becomes a column type, on top of parsing.
 *
 * Parsing accepts every type an expression may have. A column is stricter, as in
 * The engine with its default settings:
 *
 * - `Nothing`, `Nullable(Nothing)`, and arrays of them hold no data and cannot be
 *   stored (`DATA_TYPE_CANNOT_BE_USED_IN_TABLES`);
 * - `LowCardinality` over anything but a string or `UUID` is rejected as a likely
 *   mistake (`SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY`, `allow_suspicious_low_cardinality_types = 0`);
 * - a `Variant` whose members have a common supertype is ambiguous (`Variant(Int32, Int64)`
 *   cannot tell which member a value belongs to) and is rejected
 *   (`allow_suspicious_variant_types = 0`);
 * - `Nullable(Tuple(...))` is experimental in the engine and is rejected.
 *
 * The last three apply at every nesting level; the first only to the column type itself.
 * The target of a conversion (`CAST(x AS T)`, `checked_cast(x, 'T')`) gets the last three
 * ([`DataType::validate_cast_target`]): its values are created as a column's are.
 *
 * An index key is stricter again ([`DataType::validate_key`]): its values must compare,
 * which a `Variant`, `Dynamic`, `JSON`, `Geometry`, aggregate state, or `QBit` at any
 * depth rules out, and a PRIMARY KEY holds no NULL at any depth
 * ([`DataType::validate_primary_key`], `allow_nullable_key = 0`).
 */

use super::supertype::try_supertype;
use super::{DataType, GeoKind};
use crate::{Error, ErrorCode, Result};

/** Whether a PRIMARY KEY may hold NULL at any nesting level. */
const ALLOW_NULL_KEYS: bool = false;
/** Whether LowCardinality accepts types beyond String, FixedString, and UUID. */
const ALLOW_EXTRA_DICTIONARY_TYPES: bool = false;
/** Whether Variant members may have a common supertype. */
const ALLOW_AMBIGUOUS_VARIANTS: bool = false;

impl DataType {
    /**
     * Check that the type can be the type of a column.
     *
     * # Errors
     *
     * - `DATA_TYPE_CANNOT_BE_USED_IN_TABLES` — the type is `Nothing` under any number of
     *   `Array` and `Nullable` layers.
     * - `SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY` — a `LowCardinality` (at any depth) holds
     *   another type than `String`, `FixedString`, or `UUID`.
     * - `INVALID_TYPE_DEFINITION` — a `Variant` (at any depth) has two members with a
     *   common supertype, or a `Nullable` (at any depth) holds a tuple.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, ErrorCode};
     *
     * let check = |s: &str| DataType::from_name(s).unwrap().validate_column().map_err(|e| e.error_code());
     * assert!(check("LowCardinality(String)").is_ok());
     * assert_eq!(check("LowCardinality(Int8)"), Err(ErrorCode::SuspiciousTypeForLowCardinality));
     * assert_eq!(check("Array(Nothing)"), Err(ErrorCode::DataTypeCannotBeUsedInTables));
     * assert_eq!(check("Variant(Int32, Int64)"), Err(ErrorCode::InvalidTypeDefinition));
     * assert!(check("Variant(Int64, Float64)").is_ok());
     * ```
     */
    pub fn validate_column(&self) -> Result<()> {
        let mut storable = self;
        loop {
            match storable {
                DataType::Array(t) | DataType::Nullable(t) => storable = t,
                DataType::Nothing => {
                    return Err(Error::new(
                        ErrorCode::DataTypeCannotBeUsedInTables,
                        format!("Data type {self} cannot be used in tables"),
                    ));
                }
                _ => break,
            }
        }
        self.validate_cast_target()
    }

    /**
     * Check that the type can be the target of a conversion, `CAST(x AS T)` or
     * `checked_cast(x, 'T')`: the checks of [`DataType::validate_column`] at every
     * nesting level, without the one for types that hold no data (`CAST(x AS Nothing)`
     * fails as a conversion instead, and `CAST([] AS Array(Nothing))` is the empty array).
     *
     * # Errors
     *
     * - `SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY` — a `LowCardinality` (at any depth) holds
     *   another type than `String`, `FixedString`, or `UUID`.
     * - `INVALID_TYPE_DEFINITION` — a `Variant` (at any depth) has two members with a
     *   common supertype, or a `Nullable` (at any depth) holds a tuple.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, ErrorCode};
     *
     * let check = |s: &str| DataType::from_name(s).unwrap().validate_cast_target().map_err(|e| e.error_code());
     * assert!(check("Array(Nothing)").is_ok());
     * assert_eq!(check("LowCardinality(Int8)"), Err(ErrorCode::SuspiciousTypeForLowCardinality));
     * assert_eq!(check("Array(Variant(Int32, Int64))"), Err(ErrorCode::InvalidTypeDefinition));
     * ```
     */
    pub fn validate_cast_target(&self) -> Result<()> {
        check_level(self)?;
        let mut result = Ok(());
        self.for_each_child(&mut |t| {
            if result.is_ok() {
                result = check_level(t);
            }
        });
        result
    }
}

impl DataType {
    /**
     * Check that the type can be the type of an index key column: a `PRIMARY KEY`,
     * `UNIQUE`, or `CREATE INDEX` key. A key orders its values, so the type must be
     * comparable at every depth.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` — the type is or holds a `Variant`, `Dynamic`, `JSON`,
     * `Geometry`, `AggregateFunction`, `SimpleAggregateFunction`, or `QBit`.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, ErrorCode};
     *
     * let check = |s: &str| DataType::from_name(s).unwrap().validate_key().map_err(|e| e.error_code());
     * assert!(check("Tuple(Int64, Array(Nullable(String)))").is_ok());
     * assert!(check("Map(String, UInt8)").is_ok());
     * assert_eq!(check("Array(Variant(Int8, String))"), Err(ErrorCode::IllegalTypeOfArgument));
     * assert_eq!(check("AggregateFunction(sum, UInt64)"), Err(ErrorCode::IllegalTypeOfArgument));
     * ```
     */
    pub fn validate_key(&self) -> Result<()> {
        let mut offending = None;
        let mut check = |t: &DataType| {
            if offending.is_none() && !is_comparable_level(t) {
                offending = Some(t.clone());
            }
        };
        check(self);
        self.for_each_child(&mut check);
        match offending {
            None => Ok(()),
            Some(t) if t == *self => Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!("type {self} is not allowed in an index key: its values do not compare"),
            )),
            Some(t) => Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "type {self} is not allowed in an index key: its values of type {t} do not compare"
                ),
            )),
        }
    }

    /**
     * Check that the type can be the type of a PRIMARY KEY column: an index key
     * ([`DataType::validate_key`]) that holds no NULL, at any depth.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` — the type fails [`DataType::validate_key`], or is or
     * holds a `Nullable`.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, ErrorCode};
     *
     * let check = |s: &str| DataType::from_name(s).unwrap().validate_primary_key().map_err(|e| e.error_code());
     * assert!(check("Int64").is_ok());
     * assert_eq!(check("Nullable(Int64)"), Err(ErrorCode::IllegalTypeOfArgument));
     * assert_eq!(check("Array(Nullable(Int8))"), Err(ErrorCode::IllegalTypeOfArgument));
     * ```
     */
    pub fn validate_primary_key(&self) -> Result<()> {
        self.validate_key()?;
        let mut nullable = matches!(self, DataType::Nullable(_));
        self.for_each_child(&mut |t| nullable |= matches!(t, DataType::Nullable(_)));
        if !ALLOW_NULL_KEYS && nullable {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!("type {self} is not allowed in a PRIMARY KEY: a key value cannot be NULL"),
            ));
        }
        Ok(())
    }
}

/** Whether values of `t` compare, judged by `t`'s own level only (not its children). */
fn is_comparable_level(t: &DataType) -> bool {
    !matches!(
        t,
        DataType::Variant(_)
            | DataType::Dynamic { .. }
            | DataType::Json(_)
            | DataType::Geo(GeoKind::Geometry)
            | DataType::AggregateFunction(_)
            | DataType::SimpleAggregateFunction(_)
            | DataType::QBit(_)
            | DataType::Bitmap
    )
}

/** The checks of one level of a column type. */
fn check_level(t: &DataType) -> Result<()> {
    match t {
        DataType::LowCardinality(inner) => {
            // A type a dictionary cannot hold never gets here: `DataType::low_cardinality`
            // refuses it when the type is built.
            let value = inner.remove_nullable().storage_type();
            if !ALLOW_EXTRA_DICTIONARY_TYPES
                && !matches!(
                    value,
                    DataType::String | DataType::FixedString(_) | DataType::Uuid
                )
            {
                return Err(Error::new(
                    ErrorCode::SuspiciousTypeForLowCardinality,
                    format!(
                        "Creating columns of type {t} is prohibited by default due to expected negative impact on performance"
                    ),
                ));
            }
        }
        DataType::Nullable(inner) if matches!(inner.storage_type(), DataType::Tuple(_)) => {
            return Err(Error::new(
                ErrorCode::InvalidTypeDefinition,
                format!(
                    "Cannot create column with type '{t}' because Nullable Tuple types are experimental"
                ),
            ));
        }
        DataType::Variant(def) => {
            let members = &def.members;
            for i in 0..members.len() {
                for j in i + 1..members.len() {
                    // Bool is not counted as similar to the numbers.
                    if matches!(members[i], DataType::Bool) || matches!(members[j], DataType::Bool)
                    {
                        continue;
                    }
                    if !ALLOW_AMBIGUOUS_VARIANTS
                        && try_supertype(&[members[i].clone(), members[j].clone()]).is_some()
                    {
                        return Err(Error::new(
                            ErrorCode::InvalidTypeDefinition,
                            format!(
                                "Cannot create column with type '{t}' because variants '{}' and '{}' have similar types and working with values may be ambiguous",
                                members[i], members[j]
                            ),
                        ));
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/**
 * The `Nested` structure a column named `name` belongs to and its element there, when
 * the column is an `Array`: the name split at its first dot, as the engine's
 * `Nested::splitName` splits it (`n.a.b` is element `a.b` of `n`). `None` for a name
 * without a dot, or with nothing before or after it.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::split_nested_name;
 *
 * assert_eq!(split_nested_name("n.a.b"), Some(("n", "a.b")));
 * assert_eq!(split_nested_name("n"), None);
 * assert_eq!(split_nested_name(".a"), None);
 * ```
 */
pub fn split_nested_name(name: &str) -> Option<(&str, &str)> {
    match name.find('.') {
        Some(i) if i > 0 && i + 1 < name.len() => Some((&name[..i], &name[i + 1..])),
        _ => None,
    }
}

/**
 * The columns a column of type `t` named `name` becomes in a table: itself, or for
 * `Nested(a T, b U)` the array columns `name.a Array(T)` and `name.b Array(U)`, each
 * validated with [`DataType::validate_column`].
 *
 * # Errors
 *
 * The errors of [`DataType::validate_column`] for any resulting column.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{flatten_nested_column, DataType};
 *
 * let t = DataType::from_name("Nested(a UInt8, b String)").unwrap();
 * let columns = flatten_nested_column("n", &t).unwrap();
 * let printed: Vec<String> = columns.iter().map(|(n, t)| format!("{n} {t}")).collect();
 * assert_eq!(printed, ["n.a Array(UInt8)", "n.b Array(String)"]);
 * ```
 */
pub fn flatten_nested_column(name: &str, t: &DataType) -> Result<Vec<(String, DataType)>> {
    let columns = match t {
        DataType::Nested(def) => def
            .elements
            .iter()
            .enumerate()
            .map(|(i, e)| {
                (
                    format!("{name}.{}", def.element_name(i)),
                    DataType::array(e.clone()),
                )
            })
            .collect(),
        t => vec![(name.to_string(), t.clone())],
    };
    for (_, t) in &columns {
        t.validate_column()?;
    }
    Ok(columns)
}
