/*! Bidirectional CoordinatorDB/Arrow schemas, bound columns, and typed array conversion. */

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal32Array,
    Decimal64Array, Decimal128Array, Decimal256Array, DurationMicrosecondArray,
    DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray,
    Float16Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    IntervalDayTimeArray, IntervalYearMonthArray, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, MapArray, NullArray, StringArray, StructArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{
    DataType as ArrowType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use arrow::error::ArrowError;
use coordinator_fileformat::input::{InputColumn, InputSchema};
use coordinator_types::{
    BitmapValue, CastMode, Caster, DataType, DecimalWidth, Error, ErrorCode, I256, IntervalKind,
    MAX_DECIMAL_PRECISION, MapDef, Result, Row, TupleDef, U256, Value, time::TimeZone,
};
use half::f16;

const MAX_DEPTH: usize = 64;
const UUID_EXTENSION: &str = "arrow.uuid";
const BITMAP_EXTENSION: &str = "coordinatordb.bitmap";

/** Convert one result column to its Arrow field without opaque fallback types. */
pub fn to_arrow_field(column: &InputColumn) -> Result<FieldRef> {
    field_named(&column.name, &column.data_type, 0)
}

/** Convert a complete result schema once before any rows are written. */
pub fn to_arrow_schema(columns: &[InputColumn]) -> Result<SchemaRef> {
    let mut names = HashSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for column in columns {
        if !names.insert(column.name.as_str()) {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Duplicate Arrow output column {}", column.name),
            ));
        }
        fields.push(to_arrow_field(column)?);
    }
    Ok(Arc::new(Schema::new(fields)))
}

/** Infer CoordinatorDB columns from an Arrow schema and its extension metadata. */
pub fn from_arrow_schema(schema: &Schema) -> Result<InputSchema> {
    let mut names = HashSet::new();
    schema
        .fields()
        .iter()
        .map(|field| {
            if !names.insert(field.name().as_str()) {
                return Err(Error::new(
                    ErrorCode::DuplicateColumn,
                    format!("Duplicate Arrow input column {}", field.name()),
                ));
            }
            from_arrow_field(field, 0)
        })
        .collect()
}

fn field_named(name: &str, ty: &DataType, depth: usize) -> Result<FieldRef> {
    if depth > MAX_DEPTH {
        return Err(unsupported("Arrow type nesting exceeds 64 levels"));
    }
    let nullable = ty.holds_null();
    let mut field = Field::new(name, to_arrow_type(ty, depth)?, nullable);
    if matches!(ty.base(), DataType::Uuid) {
        field = field.with_metadata(HashMap::from([
            ("ARROW:extension:name".to_owned(), UUID_EXTENSION.to_owned()),
            ("ARROW:extension:metadata".to_owned(), String::new()),
        ]));
    } else if matches!(ty.base(), DataType::Bitmap) {
        field = field.with_metadata(HashMap::from([
            (
                "ARROW:extension:name".to_owned(),
                BITMAP_EXTENSION.to_owned(),
            ),
            ("ARROW:extension:metadata".to_owned(), String::new()),
        ]));
    }
    Ok(Arc::new(field))
}

fn to_arrow_type(ty: &DataType, depth: usize) -> Result<ArrowType> {
    if depth > MAX_DEPTH {
        return Err(unsupported("Arrow type nesting exceeds 64 levels"));
    }
    Ok(match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
            return to_arrow_type(inner, depth + 1);
        }
        DataType::SimpleAggregateFunction(_) | DataType::Nested(_) | DataType::Geo(_) => {
            return to_arrow_type(&ty.storage_type(), depth + 1);
        }
        DataType::Nothing => ArrowType::Null,
        DataType::Bool => ArrowType::Boolean,
        DataType::UInt8 => ArrowType::UInt8,
        DataType::UInt16 => ArrowType::UInt16,
        DataType::UInt32 | DataType::IPv4 => ArrowType::UInt32,
        DataType::UInt64 => ArrowType::UInt64,
        DataType::Int8 | DataType::Enum8(_) => ArrowType::Int8,
        DataType::Int16 | DataType::Enum16(_) => ArrowType::Int16,
        DataType::Int32 => ArrowType::Int32,
        DataType::Int64 => ArrowType::Int64,
        DataType::UInt128 | DataType::Uuid | DataType::IPv6 | DataType::Int128 => {
            ArrowType::FixedSizeBinary(16)
        }
        DataType::UInt256 | DataType::Int256 => ArrowType::FixedSizeBinary(32),
        DataType::Float16 => ArrowType::Float16,
        DataType::Float32 => ArrowType::Float32,
        DataType::Float64 => ArrowType::Float64,
        DataType::Decimal { precision, scale } if *precision <= 38 => {
            ArrowType::Decimal128(*precision, *scale as i8)
        }
        DataType::Decimal { precision, scale } => ArrowType::Decimal256(*precision, *scale as i8),
        DataType::String | DataType::Bitmap => ArrowType::Binary,
        DataType::FixedString(width) => {
            ArrowType::FixedSizeBinary(i32::try_from(*width).map_err(|_| {
                unsupported("FixedString is too wide for an Arrow fixed-size binary field")
            })?)
        }
        DataType::Date | DataType::Date32 => ArrowType::Date32,
        DataType::DateTime(tz) => ArrowType::Timestamp(
            TimeUnit::Second,
            Some(TimeZone::or_session(tz.as_ref()).name().into()),
        ),
        DataType::DateTime64(precision, tz) => ArrowType::Timestamp(
            time_unit(*precision),
            Some(TimeZone::or_session(tz.as_ref()).name().into()),
        ),
        DataType::Time => ArrowType::Time32(TimeUnit::Second),
        DataType::Time64(0) => ArrowType::Time32(TimeUnit::Second),
        DataType::Time64(3) => ArrowType::Time32(TimeUnit::Millisecond),
        DataType::Time64(6) => ArrowType::Time64(TimeUnit::Microsecond),
        DataType::Time64(9) => ArrowType::Time64(TimeUnit::Nanosecond),
        DataType::Time64(_) => {
            return Err(unsupported(
                "Arrow time fields support only second, millisecond, microsecond, and nanosecond units",
            ));
        }
        DataType::Interval(kind) => match kind.fixed_nanoseconds() {
            Some(_) if *kind == IntervalKind::Nanosecond => {
                ArrowType::Duration(TimeUnit::Nanosecond)
            }
            Some(_) if *kind == IntervalKind::Microsecond => {
                ArrowType::Duration(TimeUnit::Microsecond)
            }
            Some(_) if *kind == IntervalKind::Millisecond => {
                ArrowType::Duration(TimeUnit::Millisecond)
            }
            Some(_) if *kind == IntervalKind::Second => ArrowType::Duration(TimeUnit::Second),
            _ => ArrowType::Int64,
        },
        DataType::Array(inner) => ArrowType::List(field_named("item", inner, depth + 1)?),
        DataType::Tuple(def) => ArrowType::Struct(
            def.elements
                .iter()
                .enumerate()
                .map(|(index, element)| field_named(&def.element_name(index), element, depth + 1))
                .collect::<Result<Fields>>()?,
        ),
        DataType::Map(def) => {
            let entries = Field::new(
                "entries",
                ArrowType::Struct(Fields::from(vec![
                    field_named("key", &def.key, depth + 1)?,
                    field_named("value", &def.value, depth + 1)?,
                ])),
                false,
            );
            ArrowType::Map(Arc::new(entries), false)
        }
        DataType::BFloat16
        | DataType::Variant(_)
        | DataType::Dynamic { .. }
        | DataType::Json(_)
        | DataType::AggregateFunction(_)
        | DataType::QBit(_) => {
            return Err(unsupported(format!(
                "CoordinatorDB type {ty} has no explicit Arrow mapping"
            )));
        }
    })
}

fn time_unit(precision: u8) -> TimeUnit {
    match precision {
        0 => TimeUnit::Second,
        1..=3 => TimeUnit::Millisecond,
        4..=6 => TimeUnit::Microsecond,
        _ => TimeUnit::Nanosecond,
    }
}

fn from_arrow_field(field: &FieldRef, depth: usize) -> Result<InputColumn> {
    if depth > MAX_DEPTH {
        return Err(unsupported("Arrow type nesting exceeds 64 levels"));
    }
    if let Some(extension) = field.metadata().get("ARROW:extension:name")
        && extension != UUID_EXTENSION
        && extension != BITMAP_EXTENSION
    {
        return Err(unsupported(format!(
            "Arrow extension type {extension} is not supported"
        )));
    }
    let ty = from_arrow_type(field.data_type(), field, depth)?;
    let ty = if matches!(field.data_type(), ArrowType::Dictionary(_, _)) {
        DataType::LowCardinality(Arc::new(if field.is_nullable() {
            ty.make_nullable()
        } else {
            ty
        }))
    } else if field.is_nullable() {
        ty.make_nullable()
    } else {
        ty
    };
    Ok(InputColumn::new(field.name(), ty))
}

fn from_arrow_type(ty: &ArrowType, field: &FieldRef, depth: usize) -> Result<DataType> {
    if depth > MAX_DEPTH {
        return Err(unsupported("Arrow type nesting exceeds 64 levels"));
    }
    Ok(match ty {
        ArrowType::Null => DataType::Nothing,
        ArrowType::Boolean => DataType::Bool,
        ArrowType::Int8 => DataType::Int8,
        ArrowType::Int16 => DataType::Int16,
        ArrowType::Int32 => DataType::Int32,
        ArrowType::Int64 => DataType::Int64,
        ArrowType::UInt8 => DataType::UInt8,
        ArrowType::UInt16 => DataType::UInt16,
        ArrowType::UInt32 => DataType::UInt32,
        ArrowType::UInt64 => DataType::UInt64,
        ArrowType::Float16 => DataType::Float16,
        ArrowType::Float32 => DataType::Float32,
        ArrowType::Float64 => DataType::Float64,
        ArrowType::Decimal32(precision, scale)
        | ArrowType::Decimal64(precision, scale)
        | ArrowType::Decimal128(precision, scale)
        | ArrowType::Decimal256(precision, scale) => {
            if *precision == 0
                || *precision > MAX_DECIMAL_PRECISION
                || *scale < 0
                || *scale as u8 > *precision
            {
                return Err(unsupported(format!(
                    "Arrow decimal precision {precision} and scale {scale} are not supported"
                )));
            }
            DataType::Decimal {
                precision: *precision,
                scale: *scale as u8,
            }
        }
        ArrowType::Utf8 | ArrowType::LargeUtf8 => DataType::String,
        ArrowType::Binary | ArrowType::LargeBinary => {
            if field.metadata().get("ARROW:extension:name") == Some(&BITMAP_EXTENSION.to_owned()) {
                DataType::Bitmap
            } else {
                DataType::String
            }
        }
        ArrowType::FixedSizeBinary(width) => {
            if field.metadata().get("ARROW:extension:name") == Some(&UUID_EXTENSION.to_owned()) {
                if *width != 16 {
                    return Err(Error::new(
                        ErrorCode::IncorrectData,
                        "Arrow UUID storage must be FixedSizeBinary(16)",
                    ));
                }
                DataType::Uuid
            } else {
                if *width <= 0 {
                    return Err(unsupported(
                        "Arrow fixed-size binary width must be positive",
                    ));
                }
                DataType::FixedString(*width as u32)
            }
        }
        ArrowType::Date32 => DataType::Date32,
        ArrowType::Date64 => DataType::DateTime64(3, None),
        ArrowType::Timestamp(unit, timezone) => {
            let tz = timezone
                .as_deref()
                .filter(|name| !name.is_empty())
                .map(TimeZone::get)
                .transpose()?;
            match unit {
                TimeUnit::Second => DataType::DateTime(tz),
                _ => DataType::DateTime64(
                    match unit {
                        TimeUnit::Millisecond => 3,
                        TimeUnit::Microsecond => 6,
                        TimeUnit::Nanosecond => 9,
                        TimeUnit::Second => unreachable!(),
                    },
                    tz,
                ),
            }
        }
        ArrowType::Time32(TimeUnit::Second) => DataType::Time,
        ArrowType::Time32(TimeUnit::Millisecond) => DataType::Time64(3),
        ArrowType::Time64(TimeUnit::Microsecond) => DataType::Time64(6),
        ArrowType::Time64(TimeUnit::Nanosecond) => DataType::Time64(9),
        ArrowType::Time32(_) | ArrowType::Time64(_) => {
            return Err(unsupported("Arrow time field has an invalid unit"));
        }
        ArrowType::Duration(unit) => DataType::Interval(match unit {
            TimeUnit::Second => IntervalKind::Second,
            TimeUnit::Millisecond => IntervalKind::Millisecond,
            TimeUnit::Microsecond => IntervalKind::Microsecond,
            TimeUnit::Nanosecond => IntervalKind::Nanosecond,
        }),
        ArrowType::Interval(IntervalUnit::YearMonth) => DataType::Interval(IntervalKind::Month),
        ArrowType::Interval(IntervalUnit::DayTime) => DataType::Interval(IntervalKind::Day),
        ArrowType::Interval(IntervalUnit::MonthDayNano) => {
            return Err(unsupported(
                "Arrow month-day-nanosecond intervals have no CoordinatorDB equivalent",
            ));
        }
        ArrowType::List(child) | ArrowType::LargeList(child) => {
            DataType::array(from_arrow_field(child, depth + 1)?.data_type)
        }
        ArrowType::Struct(children) => DataType::Tuple(Arc::new(TupleDef {
            elements: children
                .iter()
                .map(|child| from_arrow_field(child, depth + 1).map(|column| column.data_type))
                .collect::<Result<_>>()?,
            names: Some(
                children
                    .iter()
                    .map(|child| child.name().as_str().into())
                    .collect(),
            ),
        })),
        ArrowType::Map(entries, _) => {
            let ArrowType::Struct(children) = entries.data_type() else {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "Arrow map entries are not a struct",
                ));
            };
            if children.len() != 2 || children[0].is_nullable() {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "Arrow map must have a non-nullable key and one value field",
                ));
            }
            DataType::Map(Arc::new(MapDef {
                key: from_arrow_field(&children[0], depth + 1)?.data_type,
                value: from_arrow_field(&children[1], depth + 1)?.data_type,
            }))
        }
        ArrowType::Dictionary(_, values) => return from_arrow_type(values, field, depth + 1),
        ArrowType::BinaryView
        | ArrowType::Utf8View
        | ArrowType::ListView(_)
        | ArrowType::LargeListView(_)
        | ArrowType::FixedSizeList(_, _)
        | ArrowType::Union(_, _)
        | ArrowType::RunEndEncoded(_, _) => {
            return Err(unsupported(format!(
                "Arrow type {ty} has no CoordinatorDB conversion"
            )));
        }
    })
}

/** One schema-bound input mapping shared by every batch of a source. */
pub struct Binding {
    schema: InputSchema,
    columns: Vec<BoundColumn>,
}

struct BoundColumn {
    source: Option<usize>,
    source_type: DataType,
    converter: ColumnConverter,
}

enum ColumnConverter {
    Identity,
    Caster(Caster),
    FixedBinary(FixedBinaryPlan),
}

#[derive(Clone, Copy)]
enum FixedBinaryKind {
    UuidOrIPv6,
    UInt128,
    Int128,
    UInt256,
    Int256,
}

enum TupleElemPlan {
    From(usize, FixedBinaryPlan),
    Default(Value),
}

enum FixedBinaryPlan {
    Scalar {
        kind: FixedBinaryKind,
        nullable: bool,
    },
    Cast(Option<Caster>),
    Array(Box<FixedBinaryPlan>),
    Tuple(Vec<TupleElemPlan>),
    Map {
        key: Box<FixedBinaryPlan>,
        value: Box<FixedBinaryPlan>,
    },
}

fn fixed_binary_kind(source: &DataType, target: &DataType) -> Option<FixedBinaryKind> {
    let DataType::FixedString(width) = source.base() else {
        return None;
    };
    match (width, target.base()) {
        (16, DataType::IPv6 | DataType::Uuid) => Some(FixedBinaryKind::UuidOrIPv6),
        (16, DataType::UInt128) => Some(FixedBinaryKind::UInt128),
        (16, DataType::Int128) => Some(FixedBinaryKind::Int128),
        (32, DataType::UInt256) => Some(FixedBinaryKind::UInt256),
        (32, DataType::Int256) => Some(FixedBinaryKind::Int256),
        _ => None,
    }
}

fn contains_fixed_binary_mapping(source: &DataType, target: &DataType) -> bool {
    if fixed_binary_kind(source, target).is_some() {
        return true;
    }
    match (source.storage_type().base(), target.storage_type().base()) {
        (DataType::Array(s), DataType::Array(t)) => contains_fixed_binary_mapping(s, t),
        (DataType::Map(s), DataType::Map(t)) => {
            contains_fixed_binary_mapping(&s.key, &t.key)
                || contains_fixed_binary_mapping(&s.value, &t.value)
        }
        (DataType::Tuple(s), DataType::Tuple(t)) => {
            if let (Some(_), Some(to_names)) = (&s.names, &t.names) {
                to_names.iter().zip(t.elements.iter()).any(|(name, to_el)| {
                    s.position(name)
                        .is_some_and(|i| contains_fixed_binary_mapping(&s.elements[i], to_el))
                })
            } else {
                s.elements.len() == t.elements.len()
                    && s.elements
                        .iter()
                        .zip(t.elements.iter())
                        .any(|(se, te)| contains_fixed_binary_mapping(se, te))
            }
        }
        _ => false,
    }
}

impl FixedBinaryPlan {
    fn plan(source: &DataType, target: &DataType) -> Result<Self> {
        if let Some(kind) = fixed_binary_kind(source, target) {
            return Ok(Self::Scalar {
                kind,
                nullable: target.holds_null(),
            });
        }
        if !contains_fixed_binary_mapping(source, target) {
            let caster = if source != target {
                Some(Caster::new(source, target, CastMode::Cast)?)
            } else {
                None
            };
            return Ok(Self::Cast(caster));
        }
        match (source.storage_type().base(), target.storage_type().base()) {
            (DataType::Array(s), DataType::Array(t)) => {
                Ok(Self::Array(Box::new(Self::plan(s, t)?)))
            }
            (DataType::Map(s), DataType::Map(t)) => Ok(Self::Map {
                key: Box::new(Self::plan(&s.key, &t.key)?),
                value: Box::new(Self::plan(&s.value, &t.value)?),
            }),
            (DataType::Tuple(s), DataType::Tuple(t)) => {
                let mut elems = Vec::with_capacity(t.elements.len());
                if let (Some(_), Some(to_names)) = (&s.names, &t.names) {
                    for (name, to_el) in to_names.iter().zip(t.elements.iter()) {
                        match s.position(name) {
                            Some(i) => {
                                elems.push(TupleElemPlan::From(
                                    i,
                                    Self::plan(&s.elements[i], to_el)?,
                                ));
                            }
                            None => elems.push(TupleElemPlan::Default(to_el.default_value())),
                        }
                    }
                } else {
                    for (i, (se, te)) in s.elements.iter().zip(t.elements.iter()).enumerate() {
                        elems.push(TupleElemPlan::From(i, Self::plan(se, te)?));
                    }
                }
                Ok(Self::Tuple(elems))
            }
            _ => Ok(Self::Cast(Some(Caster::new(
                source,
                target,
                CastMode::Cast,
            )?))),
        }
    }

    fn convert(&self, value: Value) -> Result<Value> {
        match self {
            Self::Scalar { kind, nullable } => {
                if value.is_null() {
                    return if *nullable {
                        Ok(Value::Null)
                    } else {
                        Err(Error::new(
                            ErrorCode::CannotConvertType,
                            "Cannot convert NULL to non-Nullable fixed-width target",
                        ))
                    };
                }
                let Value::String(bytes) = &value else {
                    return Ok(value);
                };
                convert_fixed_binary_bytes(bytes, *kind)
            }
            Self::Cast(Some(caster)) => caster.cast(value),
            Self::Cast(None) => Ok(value),
            Self::Array(inner) => match value {
                Value::Array(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items.into_vec() {
                        out.push(inner.convert(item)?);
                    }
                    Ok(Value::Array(out.into()))
                }
                other => Ok(other),
            },
            Self::Tuple(elems) => match value {
                Value::Tuple(items) => {
                    let mut items = items.into_vec();
                    let mut out = Vec::with_capacity(elems.len());
                    for elem in elems {
                        match elem {
                            TupleElemPlan::Default(default) => out.push(default.clone()),
                            TupleElemPlan::From(i, plan) => {
                                let item = std::mem::replace(&mut items[*i], Value::Null);
                                out.push(plan.convert(item)?);
                            }
                        }
                    }
                    Ok(Value::Tuple(out.into()))
                }
                other => Ok(other),
            },
            Self::Map {
                key,
                value: val_plan,
            } => match value {
                Value::Map(entries) => {
                    let mut out = Vec::with_capacity(entries.len());
                    for (k, v) in entries.into_vec() {
                        out.push((key.convert(k)?, val_plan.convert(v)?));
                    }
                    Ok(Value::Map(out.into()))
                }
                other => Ok(other),
            },
        }
    }
}

impl Binding {
    /** Bind target names and projection once; missing and unprojected columns receive defaults. */
    pub fn new(
        arrow: &Schema,
        expected: Option<InputSchema>,
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        let inferred = from_arrow_schema(arrow)?;
        let schema = expected.unwrap_or_else(|| inferred.clone());
        let mut target_names = HashSet::new();
        if let Some(duplicate) = schema
            .iter()
            .find(|column| !target_names.insert(column.name.as_str()))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("Duplicate Arrow target column {}", duplicate.name),
            ));
        }
        let mut positions = HashMap::new();
        for (index, column) in inferred.iter().enumerate() {
            positions.insert(column.name.as_str(), index);
        }
        let projected = projection.map(|indices| {
            let mut seen = HashSet::new();
            indices
                .iter()
                .map(|index| {
                    if *index >= schema.len() || !seen.insert(*index) {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            "Arrow projection contains an invalid or duplicate column index",
                        ));
                    }
                    Ok(*index)
                })
                .collect::<Result<HashSet<_>>>()
        });
        let projected = projected.transpose()?;
        let columns = schema
            .iter()
            .enumerate()
            .map(|(target_index, target)| {
                let selected = projected
                    .as_ref()
                    .is_none_or(|indices| indices.contains(&target_index));
                let source = selected
                    .then(|| positions.get(target.name.as_str()).copied())
                    .flatten();
                let source_type = source
                    .map(|index| inferred[index].data_type.clone())
                    .unwrap_or_else(|| target.data_type.clone());
                let converter = if source.is_some() && source_type != target.data_type {
                    if contains_fixed_binary_mapping(&source_type, &target.data_type) {
                        ColumnConverter::FixedBinary(FixedBinaryPlan::plan(
                            &source_type,
                            &target.data_type,
                        )?)
                    } else {
                        ColumnConverter::Caster(Caster::new(
                            &source_type,
                            &target.data_type,
                            CastMode::Cast,
                        )?)
                    }
                } else {
                    ColumnConverter::Identity
                };
                Ok(BoundColumn {
                    source,
                    source_type,
                    converter,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self { schema, columns })
    }

    pub fn schema(&self) -> &InputSchema {
        &self.schema
    }

    /** Materialize only bound fields from one record batch. */
    pub fn rows(&self, batch: &arrow::record_batch::RecordBatch) -> Result<Vec<Row>> {
        let mut rows = vec![Vec::with_capacity(self.schema.len()); batch.num_rows()];
        for (target, bound) in self.schema.iter().zip(&self.columns) {
            let Some(source) = bound.source else {
                let default = target.data_type.default_value();
                for row in &mut rows {
                    row.push(default.clone());
                }
                continue;
            };
            let array = batch.column(source);
            for (index, row) in rows.iter_mut().enumerate() {
                let mut value = if array.is_null(index) {
                    Value::Null
                } else {
                    decode_value(array, index, &bound.source_type, 0)?
                };
                match &bound.converter {
                    ColumnConverter::Identity => {}
                    ColumnConverter::Caster(caster) => {
                        value = caster.cast(value).map_err(|error| {
                            error.with_context(format!("Arrow column {}", target.name))
                        })?;
                    }
                    ColumnConverter::FixedBinary(plan) => {
                        value = plan.convert(value).map_err(|error| {
                            error.with_context(format!("Arrow column {}", target.name))
                        })?;
                    }
                }
                row.push(value);
            }
        }
        Ok(rows)
    }
}

fn convert_fixed_binary_bytes(bytes: &[u8], kind: FixedBinaryKind) -> Result<Value> {
    let limbs = |bytes: &[u8]| {
        let mut limbs = [0_u64; 4];
        for (index, &chunk) in bytes.as_chunks::<8>().0.iter().enumerate() {
            limbs[index] = u64::from_le_bytes(chunk);
        }
        limbs
    };
    let converted = match kind {
        FixedBinaryKind::UuidOrIPv6 => (bytes.len() == 16).then(|| {
            Value::from_u128(u128::from_be_bytes(
                bytes.try_into().expect("sixteen bytes"),
            ))
        }),
        FixedBinaryKind::UInt128 => (bytes.len() == 16).then(|| {
            let limbs = limbs(bytes);
            Value::from_u128(limbs[0] as u128 | (limbs[1] as u128) << 64)
        }),
        FixedBinaryKind::Int128 => (bytes.len() == 16).then(|| {
            let limbs = limbs(bytes);
            Value::from_i128((limbs[0] as u128 | (limbs[1] as u128) << 64) as i128)
        }),
        FixedBinaryKind::UInt256 => {
            (bytes.len() == 32).then(|| Value::UInt256(Box::new(U256(limbs(bytes)))))
        }
        FixedBinaryKind::Int256 => {
            (bytes.len() == 32).then(|| Value::Int256(Box::new(I256(limbs(bytes)))))
        }
    };
    converted.ok_or_else(|| {
        Error::new(
            ErrorCode::CannotConvertType,
            format!("Unexpected fixed-size binary byte length {}", bytes.len()),
        )
    })
}

fn decode_value(array: &ArrayRef, index: usize, ty: &DataType, depth: usize) -> Result<Value> {
    if depth > MAX_DEPTH {
        return Err(unsupported("Arrow value nesting exceeds 64 levels"));
    }
    macro_rules! primitive {
        ($array:ty, $variant:expr) => {{
            let values = array.as_any().downcast_ref::<$array>().ok_or_else(|| {
                Error::new(
                    ErrorCode::IncorrectData,
                    "Arrow physical array does not match its schema",
                )
            })?;
            return Ok(($variant)(values.value(index)));
        }};
    }
    match array.data_type() {
        ArrowType::Null => Ok(Value::Null),
        ArrowType::Boolean => primitive!(BooleanArray, |value| Value::UInt64(u64::from(value))),
        ArrowType::Int8 => primitive!(Int8Array, |value| Value::Int64(value as i64)),
        ArrowType::Int16 => primitive!(Int16Array, |value| Value::Int64(value as i64)),
        ArrowType::Int32 => primitive!(Int32Array, |value| Value::Int64(value as i64)),
        ArrowType::Int64 => primitive!(Int64Array, Value::Int64),
        ArrowType::UInt8 => primitive!(UInt8Array, |value| Value::UInt64(value as u64)),
        ArrowType::UInt16 => primitive!(UInt16Array, |value| Value::UInt64(value as u64)),
        ArrowType::UInt32 => primitive!(UInt32Array, |value| Value::UInt64(value as u64)),
        ArrowType::UInt64 => primitive!(UInt64Array, Value::UInt64),
        ArrowType::Float16 => {
            primitive!(Float16Array, |value: f16| Value::Float64(value.to_f64()))
        }
        ArrowType::Float32 => primitive!(Float32Array, |value| Value::Float64(value as f64)),
        ArrowType::Float64 => primitive!(Float64Array, Value::Float64),
        ArrowType::Decimal32(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<Decimal32Array>()
                .expect("decimal32 array");
            let width = ty.base().decimal_width().unwrap_or(DecimalWidth::W32);
            let unscaled = I256::from_i64(values.value(index) as i64);
            if !coordinator_types::fits_width(unscaled, width) {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    format!("Arrow Decimal32 value overflows target {ty}"),
                ));
            }
            Ok(Value::from_decimal(unscaled, width))
        }
        ArrowType::Decimal64(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<Decimal64Array>()
                .expect("decimal64 array");
            let width = ty.base().decimal_width().unwrap_or(DecimalWidth::W64);
            let unscaled = I256::from_i64(values.value(index));
            if !coordinator_types::fits_width(unscaled, width) {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    format!("Arrow Decimal64 value overflows target {ty}"),
                ));
            }
            Ok(Value::from_decimal(unscaled, width))
        }
        ArrowType::Decimal128(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("decimal128 array");
            let width = ty.base().decimal_width().unwrap_or(DecimalWidth::W128);
            let unscaled = I256::from_i128(values.value(index));
            if !coordinator_types::fits_width(unscaled, width) {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    format!("Arrow Decimal128 value overflows target {ty}"),
                ));
            }
            Ok(Value::from_decimal(unscaled, width))
        }
        ArrowType::Decimal256(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .expect("decimal256 array");
            let bytes = values.value(index).to_le_bytes();
            let mut limbs = [0_u64; 4];
            for (limb, &chunk) in limbs.iter_mut().zip(bytes.as_chunks::<8>().0) {
                *limb = u64::from_le_bytes(chunk);
            }
            let width = ty.base().decimal_width().unwrap_or(DecimalWidth::W256);
            let unscaled = I256(limbs);
            if !coordinator_types::fits_width(unscaled, width) {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    format!("Arrow Decimal256 value overflows target {ty}"),
                ));
            }
            Ok(Value::from_decimal(unscaled, width))
        }
        ArrowType::Utf8 => primitive!(StringArray, Value::string),
        ArrowType::LargeUtf8 => primitive!(LargeStringArray, Value::string),
        ArrowType::Binary => {
            let values = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IncorrectData,
                        "Arrow physical array does not match its schema",
                    )
                })?;
            let bytes = values.value(index);
            if matches!(ty.base(), DataType::Bitmap) {
                Ok(Value::Bitmap(BitmapValue::from_bytes(bytes)?))
            } else {
                Ok(Value::string(bytes))
            }
        }
        ArrowType::LargeBinary => {
            let values = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IncorrectData,
                        "Arrow physical array does not match its schema",
                    )
                })?;
            let bytes = values.value(index);
            if matches!(ty.base(), DataType::Bitmap) {
                Ok(Value::Bitmap(BitmapValue::from_bytes(bytes)?))
            } else {
                Ok(Value::string(bytes))
            }
        }
        ArrowType::FixedSizeBinary(_) => {
            let bytes = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("fixed-size binary array")
                .value(index);
            if matches!(ty.base(), DataType::Uuid) {
                if bytes.len() != 16 {
                    return Err(Error::new(
                        ErrorCode::IncorrectData,
                        "Arrow UUID value is not 16 bytes",
                    ));
                }
                return Ok(Value::from_u128(u128::from_be_bytes(
                    bytes.try_into().expect("16 bytes"),
                )));
            }
            Ok(Value::string(bytes))
        }
        ArrowType::Date32 => primitive!(Date32Array, |value| Value::Int64(value as i64)),
        ArrowType::Date64 => primitive!(Date64Array, Value::Int64),
        ArrowType::Timestamp(unit, _) => {
            let value = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InternalError,
                            "Arrow timestamp array type mismatch (expected second)",
                        )
                    })?
                    .value(index),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InternalError,
                            "Arrow timestamp array type mismatch (expected millisecond)",
                        )
                    })?
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InternalError,
                            "Arrow timestamp array type mismatch (expected microsecond)",
                        )
                    })?
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InternalError,
                            "Arrow timestamp array type mismatch (expected nanosecond)",
                        )
                    })?
                    .value(index),
            };
            if matches!(ty.base(), DataType::DateTime(_)) {
                u32::try_from(value)
                    .map(u64::from)
                    .map(Value::UInt64)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::CannotConvertType,
                            "Arrow timestamp is outside the DateTime range",
                        )
                    })
            } else {
                Ok(Value::Int64(value))
            }
        }
        ArrowType::Time32(TimeUnit::Second) => {
            primitive!(Time32SecondArray, |value| Value::Int64(value as i64))
        }
        ArrowType::Time32(TimeUnit::Millisecond) => {
            primitive!(Time32MillisecondArray, |value| Value::Int64(value as i64))
        }
        ArrowType::Time64(TimeUnit::Microsecond) => {
            primitive!(Time64MicrosecondArray, Value::Int64)
        }
        ArrowType::Time64(TimeUnit::Nanosecond) => primitive!(Time64NanosecondArray, Value::Int64),
        ArrowType::Duration(TimeUnit::Second) => primitive!(DurationSecondArray, Value::Int64),
        ArrowType::Duration(TimeUnit::Millisecond) => {
            primitive!(DurationMillisecondArray, Value::Int64)
        }
        ArrowType::Duration(TimeUnit::Microsecond) => {
            primitive!(DurationMicrosecondArray, Value::Int64)
        }
        ArrowType::Duration(TimeUnit::Nanosecond) => {
            primitive!(DurationNanosecondArray, Value::Int64)
        }
        ArrowType::Interval(IntervalUnit::YearMonth) => {
            primitive!(IntervalYearMonthArray, |value| Value::Int64(value as i64))
        }
        ArrowType::Interval(IntervalUnit::DayTime) => {
            let values = array
                .as_any()
                .downcast_ref::<IntervalDayTimeArray>()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IncorrectData,
                        "Arrow physical array does not match its schema",
                    )
                })?;
            let interval = values.value(index);
            if interval.milliseconds != 0 {
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    "Arrow day-time interval contains sub-day milliseconds",
                ));
            }
            Ok(Value::Int64(interval.days as i64))
        }
        ArrowType::List(_) => {
            let values = array
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("list array");
            let child = values.value(index);
            let DataType::Array(inner) = ty.storage_type().base().clone() else {
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    format!("Cannot read Arrow list as {ty}"),
                ));
            };
            decode_list(&child, &inner, depth)
        }
        ArrowType::LargeList(_) => {
            let values = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("large list array");
            let child = values.value(index);
            let DataType::Array(inner) = ty.storage_type().base().clone() else {
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    format!("Cannot read Arrow list as {ty}"),
                ));
            };
            decode_list(&child, &inner, depth)
        }
        ArrowType::Struct(_) => {
            let values = array
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("struct array");
            let DataType::Tuple(def) = ty.storage_type().base().clone() else {
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    format!("Cannot read Arrow struct as {ty}"),
                ));
            };
            if def.elements.len() != values.num_columns() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    "Arrow struct width differs from its bound tuple",
                ));
            }
            Ok(Value::Tuple(
                values
                    .columns()
                    .iter()
                    .zip(&def.elements)
                    .map(|(child, ty)| {
                        if child.is_null(index) {
                            Ok(Value::Null)
                        } else {
                            decode_value(child, index, ty, depth + 1)
                        }
                    })
                    .collect::<Result<_>>()?,
            ))
        }
        ArrowType::Map(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("map array");
            let entries = values.value(index);
            let DataType::Map(def) = ty.base() else {
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    format!("Cannot read Arrow map as {ty}"),
                ));
            };
            Ok(Value::Map(
                (0..entries.len())
                    .map(|entry| {
                        let key = if entries.column(0).is_null(entry) {
                            return Err(Error::new(
                                ErrorCode::IncorrectData,
                                "Arrow map contains a null key",
                            ));
                        } else {
                            let decoded =
                                decode_value(entries.column(0), entry, &def.key, depth + 1)?;
                            if decoded.is_null() {
                                return Err(Error::new(
                                    ErrorCode::IncorrectData,
                                    "Arrow map contains a null key",
                                ));
                            }
                            decoded
                        };
                        let value = if entries.column(1).is_null(entry) {
                            Value::Null
                        } else {
                            decode_value(entries.column(1), entry, &def.value, depth + 1)?
                        };
                        Ok((key, value))
                    })
                    .collect::<Result<_>>()?,
            ))
        }
        ArrowType::Dictionary(key_type, _) => {
            let index_in_dictionary = dictionary_key(array, index)?;
            let Some(index_in_dictionary) = index_in_dictionary else {
                return Ok(Value::Null);
            };
            macro_rules! values {
                ($keys:ty) => {{
                    let dictionary = array
                        .as_any()
                        .downcast_ref::<arrow::array::DictionaryArray<$keys>>()
                        .expect("dictionary array");
                    let values = dictionary.values();
                    if values.is_null(index_in_dictionary) {
                        if !ty.holds_null() {
                            return Err(Error::new(
                                ErrorCode::IncorrectData,
                                format!(
                                    "Arrow dictionary contains a null value for non-nullable {ty}"
                                ),
                            ));
                        }
                        Ok(Value::Null)
                    } else {
                        decode_value(
                            values,
                            index_in_dictionary,
                            &ty.remove_low_cardinality().remove_nullable(),
                            depth + 1,
                        )
                    }
                }};
            }
            match key_type.as_ref() {
                ArrowType::Int8 => values!(arrow::datatypes::Int8Type),
                ArrowType::Int16 => values!(arrow::datatypes::Int16Type),
                ArrowType::Int32 => values!(arrow::datatypes::Int32Type),
                ArrowType::Int64 => values!(arrow::datatypes::Int64Type),
                ArrowType::UInt8 => values!(arrow::datatypes::UInt8Type),
                ArrowType::UInt16 => values!(arrow::datatypes::UInt16Type),
                ArrowType::UInt32 => values!(arrow::datatypes::UInt32Type),
                ArrowType::UInt64 => values!(arrow::datatypes::UInt64Type),
                _ => Err(unsupported("Arrow dictionary indexes must be integers")),
            }
        }
        _ => Err(unsupported(format!(
            "Arrow type {} cannot be decoded",
            array.data_type()
        ))),
    }
}

fn decode_list(child: &ArrayRef, inner: &DataType, depth: usize) -> Result<Value> {
    Ok(Value::Array(
        (0..child.len())
            .map(|index| {
                if child.is_null(index) {
                    Ok(Value::Null)
                } else {
                    decode_value(child, index, inner, depth + 1)
                }
            })
            .collect::<Result<_>>()?,
    ))
}

fn dictionary_key(array: &ArrayRef, index: usize) -> Result<Option<usize>> {
    macro_rules! key {
        ($keys:ty) => {{
            return Ok(array
                .as_any()
                .downcast_ref::<arrow::array::DictionaryArray<$keys>>()
                .expect("dictionary array")
                .key(index));
        }};
    }
    match array.data_type() {
        ArrowType::Dictionary(key, _) => match key.as_ref() {
            ArrowType::Int8 => key!(arrow::datatypes::Int8Type),
            ArrowType::Int16 => key!(arrow::datatypes::Int16Type),
            ArrowType::Int32 => key!(arrow::datatypes::Int32Type),
            ArrowType::Int64 => key!(arrow::datatypes::Int64Type),
            ArrowType::UInt8 => key!(arrow::datatypes::UInt8Type),
            ArrowType::UInt16 => key!(arrow::datatypes::UInt16Type),
            ArrowType::UInt32 => key!(arrow::datatypes::UInt32Type),
            ArrowType::UInt64 => key!(arrow::datatypes::UInt64Type),
            _ => Err(unsupported("Arrow dictionary indexes must be integers")),
        },
        _ => Err(Error::internal(
            "dictionary key requested for a non-dictionary array",
        )),
    }
}

fn unsupported(message: impl Into<std::borrow::Cow<'static, str>>) -> Error {
    Error::new(ErrorCode::UnsupportedFeature, message)
}

/** Map arrow-rs failures by their typed cause, preserving CoordinatorDB errors in I/O wrappers. */
pub fn map_error(error: ArrowError) -> Error {
    match error {
        ArrowError::IoError(_, error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            Error::new(ErrorCode::AttemptToReadAfterEof, error.to_string())
        }
        ArrowError::IoError(_, error) => Error::from(error),
        ArrowError::NotYetImplemented(_) => {
            Error::new(ErrorCode::UnsupportedFeature, error.to_string())
        }
        ArrowError::IpcError(_) | ArrowError::ParseError(_) | ArrowError::SchemaError(_) => {
            Error::new(ErrorCode::FormatError, error.to_string())
        }
        ArrowError::CastError(_)
        | ArrowError::ComputeError(_)
        | ArrowError::ArithmeticOverflow(_)
        | ArrowError::DictionaryKeyOverflowError
        | ArrowError::RunEndIndexOverflowError
        | ArrowError::OffsetOverflowError(_) => {
            Error::new(ErrorCode::CannotConvertType, error.to_string())
        }
        _ => Error::new(ErrorCode::IncorrectData, error.to_string()),
    }
}

/** Build one Arrow record batch from a borrowed bounded result batch. */
pub fn to_record_batch(
    columns: &[InputColumn],
    rows: &[Row],
) -> Result<arrow::record_batch::RecordBatch> {
    let schema = to_arrow_schema(columns)?;
    let arrays = columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let values = rows.iter().map(|row| &row[index]).collect::<Vec<_>>();
            build_array(&schema.fields()[index], &column.data_type, &values, 0)
        })
        .collect::<Result<Vec<_>>>()?;
    arrow::record_batch::RecordBatch::try_new(schema, arrays).map_err(map_error)
}

fn build_array(
    field: &FieldRef,
    ty: &DataType,
    values: &[&Value],
    depth: usize,
) -> Result<ArrayRef> {
    if depth > MAX_DEPTH {
        return Err(unsupported("Arrow type nesting exceeds 64 levels"));
    }
    macro_rules! numeric {
        ($array:ty, $variant:path, $convert:expr) => {{
            let convert = $convert;
            let values = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    $variant(value) => Ok(Some(convert(value))),
                    _ => Err(invalid_value(ty, value)),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(<$array>::from_iter(values)) as ArrayRef)
        }};
    }
    match field.data_type() {
        ArrowType::Null => Ok(Arc::new(NullArray::new(values.len()))),
        ArrowType::Boolean => numeric!(BooleanArray, Value::UInt64, |value: &u64| *value != 0),
        ArrowType::Int8 => numeric!(Int8Array, Value::Int64, |value: &i64| *value as i8),
        ArrowType::Int16 => numeric!(Int16Array, Value::Int64, |value: &i64| *value as i16),
        ArrowType::Int32 => numeric!(Int32Array, Value::Int64, |value: &i64| *value as i32),
        ArrowType::Int64 => numeric!(Int64Array, Value::Int64, |value: &i64| *value),
        ArrowType::UInt8 => numeric!(UInt8Array, Value::UInt64, |value: &u64| *value as u8),
        ArrowType::UInt16 => numeric!(UInt16Array, Value::UInt64, |value: &u64| *value as u16),
        ArrowType::UInt32 => numeric!(UInt32Array, Value::UInt64, |value: &u64| *value as u32),
        ArrowType::UInt64 => numeric!(UInt64Array, Value::UInt64, |value: &u64| *value),
        ArrowType::Float16 => {
            numeric!(Float16Array, Value::Float64, |value: &f64| f16::from_f64(
                *value
            ))
        }
        ArrowType::Float32 => numeric!(Float32Array, Value::Float64, |value: &f64| *value as f32),
        ArrowType::Float64 => numeric!(Float64Array, Value::Float64, |value: &f64| *value),
        ArrowType::Decimal128(precision, scale) => {
            let values = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        return Ok(None);
                    }
                    value
                        .as_i256()
                        .and_then(I256::to_i128)
                        .map(Some)
                        .ok_or_else(|| invalid_value(ty, value))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(
                Decimal128Array::from_iter(values)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(map_error)?,
            ))
        }
        ArrowType::Decimal256(precision, scale) => {
            let values = values
                .iter()
                .map(|value| {
                    if value.is_null() {
                        return Ok(None);
                    }
                    value
                        .as_i256()
                        .map(|value| {
                            let mut bytes = Vec::with_capacity(32);
                            for limb in value.0 {
                                bytes.extend_from_slice(&limb.to_le_bytes());
                            }
                            arrow::datatypes::i256::from_le_bytes(
                                bytes.try_into().expect("32 bytes"),
                            )
                        })
                        .map(Some)
                        .ok_or_else(|| invalid_value(ty, value))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(
                Decimal256Array::from_iter(values)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(map_error)?,
            ))
        }
        ArrowType::Binary => {
            let capacity = values.iter().try_fold(0usize, |acc, value| {
                let len = match value {
                    Value::String(bytes) => bytes.len(),
                    Value::Bitmap(bm) => bm.encoded_len(),
                    _ => 0,
                };
                acc.checked_add(len)
                    .filter(|&sum| sum <= i32::MAX as usize)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::UnsupportedFeature,
                            "Arrow Binary batch exceeds 2 GiB offset limit",
                        )
                    })
            })?;
            let mut builder = arrow::array::BinaryBuilder::with_capacity(values.len(), capacity);
            let mut scratch = Vec::new();
            for value in values {
                if value.is_null() {
                    builder.append_null();
                } else if let Some(bytes) = value.as_bytes() {
                    builder.append_value(bytes);
                } else if let Some(bm) = value.as_bitmap() {
                    scratch.clear();
                    bm.to_bytes(&mut scratch);
                    builder.append_value(&scratch);
                } else {
                    return Err(invalid_value(ty, value));
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::FixedSizeBinary(width) => {
            let mut builder =
                arrow::array::FixedSizeBinaryBuilder::with_capacity(values.len(), *width);
            for value in values {
                if value.is_null() {
                    builder.append_null();
                    continue;
                }
                let bytes = fixed_bytes(value, *width as usize, ty)?;
                builder.append_value(bytes).map_err(map_error)?;
            }
            Ok(Arc::new(builder.finish()))
        }
        ArrowType::Date32 => {
            let values = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    Value::Int64(value) => i32::try_from(*value)
                        .map(Some)
                        .map_err(|_| invalid_value(ty, &Value::Int64(*value))),
                    Value::UInt64(value) => i32::try_from(*value)
                        .map(Some)
                        .map_err(|_| invalid_value(ty, &Value::UInt64(*value))),
                    _ => Err(invalid_value(ty, value)),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(Date32Array::from_iter(values)))
        }
        ArrowType::Timestamp(unit, timezone) => {
            let scale = timestamp_scale(ty, unit);
            let values = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    Value::Int64(value) => scale_timestamp(*value as i128, scale, ty),
                    Value::UInt64(value) => scale_timestamp(*value as i128, scale, ty),
                    _ => Err(invalid_value(ty, value)),
                })
                .collect::<Result<Vec<_>>>()?;
            macro_rules! timestamp {
                ($array:ty) => {
                    Arc::new(<$array>::from_iter(values).with_timezone_opt(timezone.clone()))
                        as ArrayRef
                };
            }
            Ok(match unit {
                TimeUnit::Second => timestamp!(TimestampSecondArray),
                TimeUnit::Millisecond => timestamp!(TimestampMillisecondArray),
                TimeUnit::Microsecond => timestamp!(TimestampMicrosecondArray),
                TimeUnit::Nanosecond => timestamp!(TimestampNanosecondArray),
            })
        }
        ArrowType::Time32(TimeUnit::Second) => {
            let values = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    Value::Int64(v) => i32::try_from(*v)
                        .map(Some)
                        .map_err(|_| invalid_value(ty, &Value::Int64(*v))),
                    _ => Err(invalid_value(ty, value)),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(Time32SecondArray::from_iter(values)))
        }
        ArrowType::Time32(TimeUnit::Millisecond) => {
            let values = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    Value::Int64(v) => i32::try_from(*v)
                        .map(Some)
                        .map_err(|_| invalid_value(ty, &Value::Int64(*v))),
                    _ => Err(invalid_value(ty, value)),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(Time32MillisecondArray::from_iter(values)))
        }
        ArrowType::Time64(TimeUnit::Microsecond) => {
            numeric!(Time64MicrosecondArray, Value::Int64, |value: &i64| *value)
        }
        ArrowType::Time64(TimeUnit::Nanosecond) => {
            numeric!(Time64NanosecondArray, Value::Int64, |value: &i64| *value)
        }
        ArrowType::Duration(TimeUnit::Second) => {
            numeric!(DurationSecondArray, Value::Int64, |value: &i64| *value)
        }
        ArrowType::Duration(TimeUnit::Millisecond) => {
            numeric!(DurationMillisecondArray, Value::Int64, |value: &i64| *value)
        }
        ArrowType::Duration(TimeUnit::Microsecond) => {
            numeric!(DurationMicrosecondArray, Value::Int64, |value: &i64| *value)
        }
        ArrowType::Duration(TimeUnit::Nanosecond) => {
            numeric!(DurationNanosecondArray, Value::Int64, |value: &i64| *value)
        }
        ArrowType::List(child) => {
            let DataType::Array(inner) = ty.storage_type().base().clone() else {
                return Err(invalid_type(ty));
            };
            let mut flattened = Vec::new();
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut validity = Vec::with_capacity(values.len());
            offsets.push(0_i32);
            for value in values {
                match value {
                    Value::Array(items) => {
                        flattened.extend(items.iter());
                        offsets.push(
                            i32::try_from(flattened.len())
                                .map_err(|_| unsupported("Arrow list exceeds 32-bit offsets"))?,
                        );
                        validity.push(true);
                    }
                    Value::Null => {
                        offsets.push(
                            i32::try_from(flattened.len())
                                .map_err(|_| unsupported("Arrow list exceeds 32-bit offsets"))?,
                        );
                        validity.push(false);
                    }
                    _ => return Err(invalid_value(ty, value)),
                }
            }
            let child_values = build_array(child, &inner, &flattened, depth + 1)?;
            Ok(Arc::new(
                ListArray::try_new(
                    child.clone(),
                    arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::from(offsets)),
                    child_values,
                    Some(arrow::buffer::NullBuffer::from(validity)),
                )
                .map_err(map_error)?,
            ))
        }
        ArrowType::Struct(children) => {
            let DataType::Tuple(def) = ty.storage_type().base().clone() else {
                return Err(invalid_type(ty));
            };
            if children.len() != def.elements.len() {
                return Err(invalid_type(ty));
            }
            let arrays = children
                .iter()
                .zip(&def.elements)
                .enumerate()
                .map(|(element, (child, inner))| {
                    let child_values = values
                        .iter()
                        .map(|value| match value {
                            Value::Tuple(items) => {
                                items.get(element).ok_or_else(|| invalid_value(ty, value))
                            }
                            Value::Null => Ok(*value),
                            _ => Err(invalid_value(ty, value)),
                        })
                        .collect::<Result<Vec<_>>>()?;
                    build_array(child, inner, &child_values, depth + 1)
                })
                .collect::<Result<Vec<_>>>()?;
            let validity = values
                .iter()
                .map(|value| !value.is_null())
                .collect::<Vec<_>>();
            Ok(Arc::new(
                StructArray::try_new_with_length(
                    children.clone(),
                    arrays,
                    Some(arrow::buffer::NullBuffer::from(validity)),
                    values.len(),
                )
                .map_err(map_error)?,
            ))
        }
        ArrowType::Map(_, _) => {
            let DataType::Map(def) = ty.base() else {
                return Err(invalid_type(ty));
            };
            let ArrowType::Map(entries, ordered) = field.data_type() else {
                unreachable!()
            };
            let ArrowType::Struct(children) = entries.data_type() else {
                return Err(invalid_type(ty));
            };
            let mut keys = Vec::new();
            let mut vals = Vec::new();
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut validity = Vec::with_capacity(values.len());
            offsets.push(0_i32);
            for value in values {
                match value {
                    Value::Map(entries) => {
                        for (key, value) in entries.iter() {
                            if key.is_null() {
                                return Err(Error::new(
                                    ErrorCode::CannotConvertType,
                                    "Arrow map keys cannot be null",
                                ));
                            }
                            keys.push(key);
                            vals.push(value);
                        }
                        offsets.push(
                            i32::try_from(keys.len())
                                .map_err(|_| unsupported("Arrow map exceeds 32-bit offsets"))?,
                        );
                        validity.push(true);
                    }
                    Value::Null => {
                        offsets.push(
                            i32::try_from(keys.len())
                                .map_err(|_| unsupported("Arrow map exceeds 32-bit offsets"))?,
                        );
                        validity.push(false);
                    }
                    _ => return Err(invalid_value(ty, value)),
                }
            }
            let key_array = build_array(&children[0], &def.key, &keys, depth + 1)?;
            let value_array = build_array(&children[1], &def.value, &vals, depth + 1)?;
            let entry_array = StructArray::try_new_with_length(
                children.clone(),
                vec![key_array, value_array],
                None,
                keys.len(),
            )
            .map_err(map_error)?;
            Ok(Arc::new(
                MapArray::try_new(
                    entries.clone(),
                    arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::from(offsets)),
                    entry_array,
                    Some(arrow::buffer::NullBuffer::from(validity)),
                    *ordered,
                )
                .map_err(map_error)?,
            ))
        }
        _ => Err(unsupported(format!(
            "Arrow type {} cannot be written",
            field.data_type()
        ))),
    }
}

fn fixed_bytes(value: &Value, width: usize, ty: &DataType) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(width);
    match value {
        Value::String(input) => bytes.extend_from_slice(input),
        Value::UInt128(limbs) => {
            let value = limbs[0] as u128 | (limbs[1] as u128) << 64;
            if matches!(ty.base(), DataType::Uuid | DataType::IPv6) {
                bytes.extend_from_slice(&value.to_be_bytes());
            } else {
                bytes.extend_from_slice(&value.to_le_bytes());
            }
        }
        Value::Int128(limbs) => bytes.extend_from_slice(&limbs.map(u64::to_le_bytes).concat()),
        Value::UInt256(value) => bytes.extend_from_slice(&value.0.map(u64::to_le_bytes).concat()),
        Value::Int256(value) => bytes.extend_from_slice(&value.0.map(u64::to_le_bytes).concat()),
        _ => return Err(invalid_value(ty, value)),
    }
    if bytes.len() != width {
        return Err(Error::new(
            ErrorCode::CannotConvertType,
            format!(
                "Fixed-size Arrow binary requires {width} bytes, got {}",
                bytes.len()
            ),
        ));
    }
    Ok(bytes)
}

fn invalid_type(ty: &DataType) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("CoordinatorDB type {ty} does not match its Arrow field"),
    )
}

fn invalid_value(ty: &DataType, value: &Value) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Value {value:?} is not valid for CoordinatorDB type {ty}"),
    )
}

fn timestamp_scale(ty: &DataType, unit: &TimeUnit) -> i128 {
    let precision = match ty.base() {
        DataType::DateTime64(precision, _) => precision,
        _ => return 1,
    };
    let arrow_precision = match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    };
    10_i128.pow(u32::from(arrow_precision - precision))
}

fn scale_timestamp(value: i128, scale: i128, ty: &DataType) -> Result<Option<i64>> {
    let value = value.checked_mul(scale).ok_or_else(|| {
        Error::new(
            ErrorCode::CannotConvertType,
            format!("Timestamp does not fit the Arrow representation of {ty}"),
        )
    })?;
    i64::try_from(value).map(Some).map_err(|_| {
        Error::new(
            ErrorCode::CannotConvertType,
            format!("Timestamp does not fit the Arrow representation of {ty}"),
        )
    })
}

#[cfg(test)]
mod float16_tests {
    use super::*;

    #[test]
    fn float16_round_trips_through_arrow_schema_and_batch() {
        let columns = vec![
            InputColumn::new("f", DataType::Float16),
            InputColumn::new("nf", DataType::Float16.make_nullable()),
        ];
        let arrow_schema = to_arrow_schema(&columns).unwrap();
        assert_eq!(arrow_schema.field(0).data_type(), &ArrowType::Float16);
        assert!(!arrow_schema.field(0).is_nullable());
        assert_eq!(arrow_schema.field(1).data_type(), &ArrowType::Float16);
        assert!(arrow_schema.field(1).is_nullable());

        let inferred = from_arrow_schema(&arrow_schema).unwrap();
        assert_eq!(inferred, columns);

        let rows = vec![
            vec![Value::Float64(1.5), Value::Float64(-2.25)],
            vec![Value::Float64(65504.0), Value::Null],
            vec![Value::Float64(0.0), Value::Float64(f64::INFINITY)],
        ];
        let batch = to_record_batch(&columns, &rows).unwrap();
        let binding = Binding::new(&arrow_schema, Some(columns.clone()), None).unwrap();
        let decoded = binding.rows(&batch).unwrap();
        assert_eq!(decoded, rows);
    }

    #[test]
    fn bitmap_round_trips_through_arrow_schema_and_batch() {
        let columns = vec![
            InputColumn::new("b", DataType::Bitmap),
            InputColumn::new("nb", DataType::Bitmap.make_nullable()),
        ];
        let arrow_schema = to_arrow_schema(&columns).unwrap();
        assert_eq!(arrow_schema.field(0).data_type(), &ArrowType::Binary);
        assert_eq!(
            arrow_schema.field(0).metadata().get("ARROW:extension:name"),
            Some(&BITMAP_EXTENSION.to_owned())
        );
        assert!(!arrow_schema.field(0).is_nullable());
        assert!(arrow_schema.field(1).is_nullable());

        let inferred = from_arrow_schema(&arrow_schema).unwrap();
        assert_eq!(inferred, columns);

        let rows = vec![
            vec![
                Value::Bitmap(BitmapValue::empty()),
                Value::Bitmap(BitmapValue::from_iter([1, 2, 10_000_000_000])),
            ],
            vec![
                Value::Bitmap(BitmapValue::from_iter([42, u64::MAX])),
                Value::Null,
            ],
        ];
        let batch = to_record_batch(&columns, &rows).unwrap();
        let binding = Binding::new(&arrow_schema, Some(columns.clone()), None).unwrap();
        let decoded = binding.rows(&batch).unwrap();
        assert_eq!(decoded, rows);
    }

    #[test]
    fn rejects_invalid_arrow_decimal_precision() {
        for bad in [ArrowType::Decimal128(0, 0), ArrowType::Decimal256(77, 0)] {
            let schema = Schema::new(vec![Field::new("d", bad, false)]);
            let err = from_arrow_schema(&schema).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature);
        }
    }

    #[test]
    fn rejects_datetime_timestamp_above_u32_max() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            ArrowType::Timestamp(TimeUnit::Second, Some("UTC".into())),
            false,
        )]));
        let array = Arc::new(
            TimestampSecondArray::from_iter_values([i64::from(u32::MAX) + 1]).with_timezone("UTC"),
        ) as ArrayRef;
        let batch = arrow::record_batch::RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
        let binding = Binding::new(&schema, None, None).unwrap();
        let err = binding.rows(&batch).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotConvertType);
    }

    #[test]
    fn nested_wide_integers_round_trip_through_arrow_binding() {
        let columns = vec![
            InputColumn::new("u128s", DataType::array(DataType::UInt128)),
            InputColumn::new("i128s", DataType::array(DataType::Int128.make_nullable())),
            InputColumn::new(
                "pair",
                DataType::from_name("Tuple(a UInt256, b String)").unwrap(),
            ),
            InputColumn::new("m", DataType::from_name("Map(String, Int256)").unwrap()),
        ];
        let arrow_schema = to_arrow_schema(&columns).unwrap();
        let rows = vec![vec![
            Value::Array(Box::new([
                Value::from_u128(42),
                Value::from_u128(u128::MAX - 5),
            ])),
            Value::Array(Box::new([
                Value::from_i128(-999_999_999_999_999),
                Value::Null,
            ])),
            Value::Tuple(Box::new([
                Value::UInt256(Box::new(U256([1, 2, 3, 4]))),
                Value::string("ok"),
            ])),
            Value::Map(Box::new([(
                Value::string("k"),
                Value::Int256(Box::new(I256::from_i128(-123456789))),
            )])),
        ]];
        let batch = to_record_batch(&columns, &rows).unwrap();
        let binding = Binding::new(&arrow_schema, Some(columns.clone()), None).unwrap();
        let decoded = binding.rows(&batch).unwrap();
        assert_eq!(decoded, rows);
    }
}
