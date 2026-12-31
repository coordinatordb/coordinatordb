/*! Bounded MessagePack row arrays, typed values, schema inference, and output. */

use std::io::{Read, Write};

use coordinator_types::{
    DataType, DecimalWidth, Error, ErrorCode, I256, Result, Row, U256, Value, round_to_f16,
    u128_from_limbs,
};
use rmp::Marker;
use rmp::decode::{
    read_array_len, read_bin_len, read_bool, read_ext_meta, read_f32, read_f64, read_i8, read_i16,
    read_i32, read_i64, read_map_len, read_nfix, read_nil, read_pfix, read_str_len, read_u8,
    read_u16, read_u32, read_u64,
};

use crate::input::{InputColumn, InputConfig, InputSchema, merge_inferred};
use crate::options::{FormatOptions, MessagePackUuidFormat};
use crate::output::OutputBatch;

const MAX_DEPTH: usize = 64;
const UUID_EXT: i8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IntWidth {
    W8,
    W16,
    W32,
    W64,
}

#[derive(Clone, Debug, PartialEq)]
enum Pack {
    Null,
    Bool(bool),
    UInt(u64, IntWidth),
    Int(i64, IntWidth),
    F32(f32),
    F64(f64),
    Str(Vec<u8>),
    Bin(Vec<u8>),
    Array(Vec<Pack>),
    Map(Vec<(Pack, Pack)>),
    Ext(i8, Vec<u8>),
}

enum ParseError {
    Incomplete,
    Invalid(Error),
}

type ParseResult<T> = std::result::Result<T, ParseError>;

fn take<'a>(input: &mut &'a [u8], length: usize) -> ParseResult<&'a [u8]> {
    if input.len() < length {
        return Err(ParseError::Incomplete);
    }
    let (head, tail) = input.split_at(length);
    *input = tail;
    Ok(head)
}

fn parse_pack(input: &mut &[u8], depth: usize) -> ParseResult<Pack> {
    if depth > MAX_DEPTH {
        return Err(ParseError::Invalid(Error::new(
            ErrorCode::TooDeepRecursion,
            "MessagePack value exceeds the nesting limit",
        )));
    }
    let marker = Marker::from_u8(*input.first().ok_or(ParseError::Incomplete)?);
    macro_rules! decoded {
        ($call:expr) => {
            $call.map_err(|_| ParseError::Incomplete)?
        };
    }
    let pack = match marker {
        Marker::FixPos(_) => Pack::UInt(decoded!(read_pfix(input)) as u64, IntWidth::W8),
        Marker::FixNeg(_) => Pack::Int(decoded!(read_nfix(input)) as i64, IntWidth::W8),
        Marker::U8 => Pack::UInt(decoded!(read_u8(input)) as u64, IntWidth::W8),
        Marker::U16 => Pack::UInt(decoded!(read_u16(input)) as u64, IntWidth::W16),
        Marker::U32 => Pack::UInt(decoded!(read_u32(input)) as u64, IntWidth::W32),
        Marker::U64 => Pack::UInt(decoded!(read_u64(input)), IntWidth::W64),
        Marker::I8 => Pack::Int(decoded!(read_i8(input)) as i64, IntWidth::W8),
        Marker::I16 => Pack::Int(decoded!(read_i16(input)) as i64, IntWidth::W16),
        Marker::I32 => Pack::Int(decoded!(read_i32(input)) as i64, IntWidth::W32),
        Marker::I64 => Pack::Int(decoded!(read_i64(input)), IntWidth::W64),
        Marker::F32 => Pack::F32(decoded!(read_f32(input))),
        Marker::F64 => Pack::F64(decoded!(read_f64(input))),
        Marker::Null => {
            decoded!(read_nil(input));
            Pack::Null
        }
        Marker::True | Marker::False => Pack::Bool(decoded!(read_bool(input))),
        Marker::FixStr(_) | Marker::Str8 | Marker::Str16 | Marker::Str32 => {
            let length = decoded!(read_str_len(input)) as usize;
            Pack::Str(take(input, length)?.to_vec())
        }
        Marker::Bin8 | Marker::Bin16 | Marker::Bin32 => {
            let length = decoded!(read_bin_len(input)) as usize;
            Pack::Bin(take(input, length)?.to_vec())
        }
        Marker::FixArray(_) | Marker::Array16 | Marker::Array32 => {
            let length = decoded!(read_array_len(input)) as usize;
            if length > input.len() {
                return Err(ParseError::Incomplete);
            }
            let mut items = Vec::with_capacity(length);
            for _ in 0..length {
                items.push(parse_pack(input, depth + 1)?);
            }
            Pack::Array(items)
        }
        Marker::FixMap(_) | Marker::Map16 | Marker::Map32 => {
            let length = decoded!(read_map_len(input)) as usize;
            if length > input.len() / 2 {
                return Err(ParseError::Incomplete);
            }
            let mut entries = Vec::with_capacity(length);
            for _ in 0..length {
                entries.push((parse_pack(input, depth + 1)?, parse_pack(input, depth + 1)?));
            }
            Pack::Map(entries)
        }
        Marker::FixExt1
        | Marker::FixExt2
        | Marker::FixExt4
        | Marker::FixExt8
        | Marker::FixExt16
        | Marker::Ext8
        | Marker::Ext16
        | Marker::Ext32 => {
            let meta = decoded!(read_ext_meta(input));
            Pack::Ext(meta.typeid, take(input, meta.size as usize)?.to_vec())
        }
        Marker::Reserved => {
            return Err(ParseError::Invalid(Error::new(
                ErrorCode::FormatError,
                "MessagePack contains the reserved 0xc1 marker",
            )));
        }
    };
    Ok(pack)
}

/** Incremental value framing with bounded depth and no decoded-value allocations. */
struct Scanner {
    stack: Vec<u64>,
    started: bool,
    done: bool,
    payload: usize,
    max_values: usize,
}

impl Default for Scanner {
    fn default() -> Self {
        Self {
            stack: Vec::new(),
            started: false,
            done: false,
            payload: 0,
            max_values: usize::MAX,
        }
    }
}

impl Scanner {
    fn push(&mut self, bytes: &[u8]) -> Result<(bool, usize)> {
        let mut index = 0usize;
        while index < bytes.len() && !self.done {
            if self.payload != 0 {
                let skipped = self.payload.min(bytes.len() - index);
                self.payload -= skipped;
                index += skipped;
                if self.payload == 0 {
                    self.finish_value()?;
                }
                continue;
            }
            let start = index;
            let marker = Marker::from_u8(bytes[index]);
            index += 1;
            if marker == Marker::Reserved {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    "MessagePack contains the reserved 0xc1 marker",
                ));
            }
            if !self.started
                && !matches!(
                    marker,
                    Marker::FixArray(_) | Marker::Array16 | Marker::Array32
                )
            {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "MessagePack row must be an array",
                ));
            }
            self.started = true;
            match marker {
                Marker::FixPos(_)
                | Marker::FixNeg(_)
                | Marker::Null
                | Marker::True
                | Marker::False => self.finish_value()?,
                Marker::U8 | Marker::I8 => self.payload = 1,
                Marker::U16 | Marker::I16 => self.payload = 2,
                Marker::U32 | Marker::I32 | Marker::F32 => self.payload = 4,
                Marker::U64 | Marker::I64 | Marker::F64 => self.payload = 8,
                Marker::FixStr(_) | Marker::Str8 | Marker::Str16 | Marker::Str32 => {
                    let Some(length) =
                        read_header(bytes, &mut index, |input| read_str_len(input).ok())
                    else {
                        return Ok((false, start));
                    };
                    self.set_payload(length as usize)?;
                }
                Marker::Bin8 | Marker::Bin16 | Marker::Bin32 => {
                    let Some(length) =
                        read_header(bytes, &mut index, |input| read_bin_len(input).ok())
                    else {
                        return Ok((false, start));
                    };
                    self.set_payload(length as usize)?;
                }
                Marker::FixArray(_) | Marker::Array16 | Marker::Array32 => {
                    let Some(length) =
                        read_header(bytes, &mut index, |input| read_array_len(input).ok())
                    else {
                        return Ok((false, start));
                    };
                    self.start_container(length as usize)?;
                }
                Marker::FixMap(_) | Marker::Map16 | Marker::Map32 => {
                    let Some(length) =
                        read_header(bytes, &mut index, |input| read_map_len(input).ok())
                    else {
                        return Ok((false, start));
                    };
                    let values = length.checked_mul(2).ok_or_else(|| {
                        Error::new(ErrorCode::FormatError, "MessagePack map length overflows")
                    })?;
                    self.start_container(values as usize)?;
                }
                Marker::FixExt1
                | Marker::FixExt2
                | Marker::FixExt4
                | Marker::FixExt8
                | Marker::FixExt16
                | Marker::Ext8
                | Marker::Ext16
                | Marker::Ext32 => {
                    let Some(meta) =
                        read_header(bytes, &mut index, |input| read_ext_meta(input).ok())
                    else {
                        return Ok((false, start));
                    };
                    self.set_payload(meta.size as usize)?;
                }
                Marker::Reserved => {
                    return Err(Error::new(
                        ErrorCode::FormatError,
                        "MessagePack contains the reserved 0xc1 marker",
                    ));
                }
            }
        }
        Ok((self.done, index))
    }

    fn set_payload(&mut self, length: usize) -> Result<()> {
        self.payload = length;
        if length == 0 {
            self.finish_value()?;
        }
        Ok(())
    }

    fn start_container(&mut self, values: usize) -> Result<()> {
        if values > self.max_values {
            return Err(record_too_large());
        }
        if self.stack.len() >= MAX_DEPTH {
            return Err(Error::new(
                ErrorCode::TooDeepRecursion,
                "MessagePack value exceeds the nesting limit",
            ));
        }
        self.started = true;
        if values == 0 {
            self.finish_value()
        } else {
            self.stack.push(values as u64);
            Ok(())
        }
    }

    fn finish_value(&mut self) -> Result<()> {
        loop {
            let Some(remaining) = self.stack.last_mut() else {
                self.done = true;
                return Ok(());
            };
            *remaining = remaining.checked_sub(1).ok_or_else(|| {
                Error::new(
                    ErrorCode::FormatError,
                    "MessagePack container has too many values",
                )
            })?;
            if *remaining != 0 {
                return Ok(());
            }
            self.stack.pop();
            if self.stack.is_empty() {
                self.done = true;
                return Ok(());
            }
        }
    }
}

fn read_header<T>(
    bytes: &[u8],
    index: &mut usize,
    read: impl FnOnce(&mut &[u8]) -> Option<T>,
) -> Option<T> {
    let mut input = &bytes[*index - 1..];
    let value = read(&mut input)?;
    *index = bytes.len() - input.len();
    Some(value)
}

struct RawDecoder {
    buffer: Vec<u8>,
    row_start: usize,
    offset: usize,
    scanner: Scanner,
    max_record_bytes: usize,
    columns: Option<usize>,
}

impl RawDecoder {
    fn new(columns: Option<usize>, max_record_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            row_start: 0,
            offset: 0,
            scanner: Scanner {
                max_values: max_record_bytes,
                ..Scanner::default()
            },
            max_record_bytes,
            columns,
        }
    }

    fn push_next(&mut self, bytes: &[u8], finish: bool) -> Result<(Option<Vec<Pack>>, usize)> {
        let supplied = bytes.len();
        let mut bytes = bytes;
        loop {
            if let Some(row) = self.decode_next(finish && bytes.is_empty())? {
                return Ok((Some(row), supplied - bytes.len()));
            }
            if bytes.is_empty() {
                return Ok((None, supplied));
            }
            let pending = self.buffer.len() - self.row_start;
            let room = self
                .max_record_bytes
                .checked_add(1)
                .and_then(|limit| limit.checked_sub(pending))
                .ok_or_else(record_too_large)?;
            let length = room.min(bytes.len());
            if length == 0 {
                return Err(record_too_large());
            }
            self.buffer.extend_from_slice(&bytes[..length]);
            bytes = &bytes[length..];
        }
    }

    fn decode_next(&mut self, finish: bool) -> Result<Option<Vec<Pack>>> {
        let start = self.row_start;
        let (complete, used) = self.scanner.push(&self.buffer[self.offset..])?;
        self.offset += used;
        if !complete {
            if finish && self.scanner.started {
                return Err(Error::new(
                    ErrorCode::AttemptToReadAfterEof,
                    "MessagePack ended in the middle of a row",
                ));
            }
            return Ok(None);
        }
        let consumed = self.offset - start;
        if consumed > self.max_record_bytes {
            return Err(record_too_large());
        }
        let mut input = &self.buffer[start..self.offset];
        let row = match parse_pack(&mut input, 1) {
            Ok(Pack::Array(row)) if input.is_empty() => row,
            Ok(_) => {
                return Err(Error::internal(format!(
                    "MessagePack scanner and row parser disagree at {start}..{}: {:02x?}",
                    self.offset,
                    &self.buffer[start..self.offset]
                )));
            }
            Err(ParseError::Incomplete) => {
                return Err(Error::internal(
                    "MessagePack scanner accepted a partial row",
                ));
            }
            Err(ParseError::Invalid(error)) => return Err(error),
        };
        if let Some(columns) = self.columns
            && row.len() != columns
        {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "MessagePack row has {} columns, expected {columns}",
                    row.len()
                ),
            ));
        }
        self.scanner = Scanner {
            max_values: self.max_record_bytes,
            ..Scanner::default()
        };
        self.row_start = self.offset;
        if self.offset == self.buffer.len() {
            self.buffer.clear();
            self.offset = 0;
            self.row_start = 0;
        } else if self.offset >= 64 * 1024 {
            self.buffer.drain(..self.offset);
            self.offset = 0;
            self.row_start = 0;
        }
        Ok(Some(row))
    }
}

/** A schema-bound incremental MessagePack decoder. */
pub struct Decoder {
    schema: InputSchema,
    raw: RawDecoder,
}

impl Decoder {
    pub fn new(schema: InputSchema, config: InputConfig, options: &FormatOptions) -> Result<Self> {
        let configured = usize::try_from(options.messagepack_columns_per_row).map_err(|_| {
            Error::new(
                ErrorCode::ColumnCountMismatch,
                "messagepack_columns_per_row does not fit this platform",
            )
        })?;
        if configured != 0 && configured != schema.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "messagepack_columns_per_row is {configured}, but the structure has {} columns",
                    schema.len()
                ),
            ));
        }
        Ok(Self {
            raw: RawDecoder::new(Some(schema.len()), config.max_record_bytes),
            schema,
        })
    }

    pub fn push(&mut self, bytes: &[u8], finish: bool) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        let mut input = bytes;
        loop {
            let (row, consumed) = self.push_next(input, finish)?;
            input = &input[consumed..];
            let Some(row) = row else {
                break;
            };
            rows.push(row);
        }
        Ok(rows)
    }

    /** Decode at most one row and report how many supplied bytes were consumed. */
    pub fn push_next(&mut self, bytes: &[u8], finish: bool) -> Result<(Option<Row>, usize)> {
        let (row, consumed) = self.raw.push_next(bytes, finish)?;
        let Some(row) = row else {
            return Ok((None, consumed));
        };
        Ok((
            Some(
                row.iter()
                    .zip(&self.schema)
                    .map(|(value, column)| convert(&column.data_type, value))
                    .collect::<Result<Row>>()?,
            ),
            consumed,
        ))
    }
}

fn convert(ty: &DataType, pack: &Pack) -> Result<Value> {
    if matches!(pack, Pack::Null) {
        return if ty.is_nullable_or_lc_nullable()
            || matches!(
                ty,
                DataType::Variant(_) | DataType::Dynamic { .. } | DataType::Nothing
            ) {
            Ok(Value::Null)
        } else {
            Err(conversion(ty, "NULL into a non-nullable column"))
        };
    }
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => convert(inner, pack),
        DataType::SimpleAggregateFunction(signature) => convert(&signature.args[0], pack),
        DataType::Array(element) => {
            let Pack::Array(items) = pack else {
                return Err(conversion(ty, "non-array value"));
            };
            Ok(Value::Array(
                items
                    .iter()
                    .map(|item| convert(element, item))
                    .collect::<Result<Vec<_>>>()?
                    .into(),
            ))
        }
        DataType::Nested(def) => {
            let tuple = DataType::Tuple(def.clone());
            let Pack::Array(items) = pack else {
                return Err(conversion(ty, "non-array value"));
            };
            Ok(Value::Array(
                items
                    .iter()
                    .map(|item| convert(&tuple, item))
                    .collect::<Result<Vec<_>>>()?
                    .into(),
            ))
        }
        DataType::Tuple(def) => {
            let Pack::Array(items) = pack else {
                return Err(conversion(ty, "non-array value"));
            };
            if items.len() != def.elements.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "MessagePack tuple has {} elements, expected {}",
                        items.len(),
                        def.elements.len()
                    ),
                ));
            }
            Ok(Value::Tuple(
                items
                    .iter()
                    .zip(&def.elements)
                    .map(|(item, ty)| convert(ty, item))
                    .collect::<Result<Vec<_>>>()?
                    .into(),
            ))
        }
        DataType::Map(def) => {
            let Pack::Map(entries) = pack else {
                return Err(conversion(ty, "non-map value"));
            };
            Ok(Value::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((convert(&def.key, key)?, convert(&def.value, value)?)))
                    .collect::<Result<Vec<_>>>()?
                    .into(),
            ))
        }
        DataType::String => match pack {
            Pack::Str(bytes) | Pack::Bin(bytes) => Ok(Value::String(bytes.clone().into())),
            _ => Err(conversion(ty, "non-string value")),
        },
        DataType::Bitmap => match pack {
            Pack::Bin(bytes) => Ok(Value::Bitmap(coordinator_types::BitmapValue::from_bytes(
                bytes,
            )?)),
            Pack::Str(bytes) => Ok(Value::Bitmap(coordinator_types::BitmapValue::parse_text(
                bytes,
            )?)),
            _ => Err(conversion(ty, "non-bitmap value")),
        },
        DataType::FixedString(length) => match pack {
            Pack::Str(bytes) | Pack::Bin(bytes) => {
                if bytes.len() > *length as usize {
                    return Err(Error::new(
                        ErrorCode::TooLargeStringSize,
                        format!("String is too long for FixedString({length})"),
                    ));
                }
                let mut bytes = bytes.clone();
                bytes.resize(*length as usize, 0);
                Ok(Value::String(bytes.into()))
            }
            _ => Err(conversion(ty, "non-string value")),
        },
        DataType::Uuid => convert_uuid(pack),
        DataType::IPv6 => {
            let Pack::Bin(bytes) = pack else {
                return Err(conversion(ty, "non-binary value"));
            };
            let bytes: [u8; 16] = bytes.as_slice().try_into().map_err(|_| {
                Error::new(
                    ErrorCode::IncorrectData,
                    "IPv6 payload must contain 16 bytes",
                )
            })?;
            Ok(Value::from_u128(u128::from_be_bytes(bytes)))
        }
        DataType::UInt128 | DataType::Int128 => {
            let Pack::Bin(bytes) = pack else {
                return Err(conversion(ty, "non-binary wide integer"));
            };
            let limbs = read_limbs::<2>(bytes, ty)?;
            Ok(if matches!(ty, DataType::UInt128) {
                Value::UInt128(limbs)
            } else {
                Value::Int128(limbs)
            })
        }
        DataType::UInt256 | DataType::Int256 => {
            let Pack::Bin(bytes) = pack else {
                return Err(conversion(ty, "non-binary wide integer"));
            };
            let limbs = read_limbs::<4>(bytes, ty)?;
            Ok(if matches!(ty, DataType::UInt256) {
                Value::UInt256(Box::new(U256(limbs)))
            } else {
                Value::Int256(Box::new(I256(limbs)))
            })
        }
        DataType::Decimal { precision, .. } => convert_decimal(ty, *precision, pack),
        DataType::Float16 => {
            let Some(value) = float_value(pack) else {
                return Err(conversion(ty, "non-Float16 value"));
            };
            Ok(Value::Float64(round_to_f16(value)))
        }
        DataType::Float32 => {
            let Some(value) = float_value(pack) else {
                return Err(conversion(ty, "non-Float32 value"));
            };
            Ok(Value::Float64((value as f32) as f64))
        }
        DataType::Float64 => {
            let Some(value) = float_value(pack) else {
                return Err(conversion(ty, "non-Float64 value"));
            };
            Ok(Value::Float64(value))
        }
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::DateTime64(..)
        | DataType::IPv4
        | DataType::Enum8(_)
        | DataType::Enum16(_) => convert_integer(ty, pack),
        _ => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("message_pack input does not support {ty}"),
        )),
    }
}

fn float_value(pack: &Pack) -> Option<f64> {
    match pack {
        Pack::F32(value) => Some(*value as f64),
        Pack::F64(value) => Some(*value),
        Pack::UInt(value, _) => Some(*value as f64),
        Pack::Int(value, _) => Some(*value as f64),
        Pack::Bool(value) => Some(f64::from(*value)),
        _ => None,
    }
}

fn integer(pack: &Pack) -> Option<(bool, u128)> {
    match pack {
        Pack::UInt(value, _) => Some((false, *value as u128)),
        Pack::Int(value, _) => Some((*value < 0, value.unsigned_abs() as u128)),
        Pack::Bool(value) => Some((false, *value as u128)),
        _ => None,
    }
}

fn unsigned_checked(negative: bool, magnitude: u128, bits: u32) -> Option<u64> {
    if negative || bits > 64 || magnitude > (u64::MAX >> (64 - bits)) as u128 {
        return None;
    }
    Some(magnitude as u64)
}

fn signed_checked(negative: bool, magnitude: u128, bits: u32) -> Option<i64> {
    if bits == 0 || bits > 64 {
        return None;
    }
    let boundary = 1u128 << (bits - 1);
    if negative {
        if magnitude > boundary {
            return None;
        }
        if magnitude == boundary {
            return Some(if bits == 64 {
                i64::MIN
            } else {
                -(1i64 << (bits - 1))
            });
        }
        Some(-(magnitude as i64))
    } else if magnitude >= boundary {
        None
    } else {
        Some(magnitude as i64)
    }
}

fn convert_integer(ty: &DataType, pack: &Pack) -> Result<Value> {
    let Some((negative, magnitude)) = integer(pack) else {
        return Err(conversion(ty, "non-integer value"));
    };
    let overflow = || conversion(ty, "integer is out of range");
    match ty {
        DataType::Bool => Ok(Value::UInt64(
            unsigned_checked(negative, magnitude, 1).ok_or_else(overflow)?,
        )),
        DataType::UInt8 => Ok(Value::UInt64(
            unsigned_checked(negative, magnitude, 8).ok_or_else(overflow)?,
        )),
        DataType::UInt16 | DataType::Date => Ok(Value::UInt64(
            unsigned_checked(negative, magnitude, 16).ok_or_else(overflow)?,
        )),
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => Ok(Value::UInt64(
            unsigned_checked(negative, magnitude, 32).ok_or_else(overflow)?,
        )),
        DataType::UInt64 => Ok(Value::UInt64(
            unsigned_checked(negative, magnitude, 64).ok_or_else(overflow)?,
        )),
        DataType::Int8 => Ok(Value::Int64(
            signed_checked(negative, magnitude, 8).ok_or_else(overflow)?,
        )),
        DataType::Int16 => Ok(Value::Int64(
            signed_checked(negative, magnitude, 16).ok_or_else(overflow)?,
        )),
        DataType::Int32 | DataType::Date32 => Ok(Value::Int64(
            signed_checked(negative, magnitude, 32).ok_or_else(overflow)?,
        )),
        DataType::Int64 => Ok(Value::Int64(
            signed_checked(negative, magnitude, 64).ok_or_else(overflow)?,
        )),
        DataType::DateTime64(..) => match pack {
            // DateTime64 uses unsigned MessagePack bits even when the signed ticks are negative.
            Pack::UInt(value, _) => Ok(Value::Int64(*value as i64)),
            Pack::Int(value, _) => Ok(Value::Int64(*value)),
            Pack::Bool(value) => Ok(Value::Int64(*value as i64)),
            _ => Err(conversion(ty, "non-integer value")),
        },
        DataType::Enum8(def) => {
            let value = signed_checked(negative, magnitude, 8).ok_or_else(overflow)?;
            if def.name_of(value as i16).is_none() {
                return Err(conversion(ty, "integer is not an enum element"));
            }
            Ok(Value::Int64(value))
        }
        DataType::Enum16(def) => {
            let value = signed_checked(negative, magnitude, 16).ok_or_else(overflow)?;
            if def.name_of(value as i16).is_none() {
                return Err(conversion(ty, "integer is not an enum element"));
            }
            Ok(Value::Int64(value))
        }
        _ => Err(conversion(ty, "unsupported integer target")),
    }
}

fn convert_uuid(pack: &Pack) -> Result<Value> {
    match pack {
        Pack::Ext(UUID_EXT, bytes) => {
            let bytes: [u8; 16] = bytes.as_slice().try_into().map_err(|_| {
                Error::new(
                    ErrorCode::IncorrectData,
                    "UUID extension must contain 16 bytes",
                )
            })?;
            Ok(Value::from_u128(u128::from_be_bytes(bytes)))
        }
        Pack::Ext(other, _) => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("MessagePack extension type {other} is not supported"),
        )),
        Pack::Str(text) => coordinator_types::read_text_checked(&DataType::Uuid, text),
        Pack::Bin(bytes) => {
            let Ok(raw) = <[u8; 16]>::try_from(bytes.as_slice()) else {
                return Err(Error::new(
                    ErrorCode::IncorrectData,
                    "Binary UUID must contain 16 bytes",
                ));
            };
            let high = u64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ]);
            let low = u64::from_le_bytes([
                raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
            ]);
            Ok(Value::UInt128([low, high]))
        }
        _ => Err(conversion(&DataType::Uuid, "non-UUID value")),
    }
}

fn convert_decimal(ty: &DataType, precision: u8, pack: &Pack) -> Result<Value> {
    match DecimalWidth::of_precision(precision) {
        DecimalWidth::W32 => {
            let Some((negative, magnitude)) = integer(pack) else {
                return Err(conversion(ty, "non-integer Decimal32"));
            };
            let value = signed_checked(negative, magnitude, 32)
                .ok_or_else(|| conversion(ty, "integer is out of range for Decimal32"))?;
            Ok(Value::Int64(value))
        }
        DecimalWidth::W64 => {
            let Some((negative, magnitude)) = integer(pack) else {
                return Err(conversion(ty, "non-integer Decimal64"));
            };
            let value = signed_checked(negative, magnitude, 64)
                .ok_or_else(|| conversion(ty, "integer is out of range for Decimal64"))?;
            Ok(Value::Int64(value))
        }
        DecimalWidth::W128 => {
            let Pack::Bin(bytes) = pack else {
                return Err(conversion(ty, "non-binary Decimal128"));
            };
            Ok(Value::Int128(read_limbs::<2>(bytes, ty)?))
        }
        DecimalWidth::W256 => {
            let Pack::Bin(bytes) = pack else {
                return Err(conversion(ty, "non-binary Decimal256"));
            };
            Ok(Value::Int256(Box::new(I256(read_limbs::<4>(bytes, ty)?))))
        }
    }
}

fn read_limbs<const N: usize>(bytes: &[u8], ty: &DataType) -> Result<[u64; N]> {
    if bytes.len() != N * 8 {
        return Err(Error::new(
            ErrorCode::IncorrectData,
            format!("{ty} payload must contain {} bytes", N * 8),
        ));
    }
    let mut limbs = [0; N];
    for (limb, bytes) in limbs.iter_mut().zip(bytes.as_chunks::<8>().0) {
        *limb = u64::from_le_bytes(*bytes);
    }
    Ok(limbs)
}

fn conversion(ty: &DataType, detail: &str) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Cannot read MessagePack {detail} as {ty}"),
    )
}

fn record_too_large() -> Error {
    Error::new(
        ErrorCode::FormatError,
        "Input record exceeds the configured size limit",
    )
}

/** Infer a schema from a bounded sequence of row arrays. */
pub fn infer_schema(
    reader: &mut dyn Read,
    config: InputConfig,
    options: &FormatOptions,
) -> Result<InputSchema> {
    let configured = usize::try_from(options.messagepack_columns_per_row).map_err(|_| {
        Error::new(
            ErrorCode::ColumnCountMismatch,
            "messagepack_columns_per_row does not fit this platform",
        )
    })?;
    if configured > config.max_record_bytes {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "messagepack_columns_per_row exceeds the input record limit",
        ));
    }
    let mut decoder = RawDecoder::new(
        (configured != 0).then_some(configured),
        config.max_record_bytes,
    );
    let mut columns: InputSchema = Vec::new();
    let mut initialized = false;
    let mut rows = 0usize;
    let mut preview_bytes = 0usize;
    let mut eof = false;
    while preview_bytes < config.preview_bytes && rows < config.preview_rows && !eof {
        let mut buffer = [0; 8192];
        let wanted = buffer.len().min(config.preview_bytes - preview_bytes);
        let read = reader.read(&mut buffer[..wanted])?;
        preview_bytes += read;
        eof = read == 0;
        let mut input = &buffer[..read];
        loop {
            let (row, consumed) = decoder.push_next(input, eof)?;
            input = &input[consumed..];
            let Some(row) = row else {
                break;
            };
            if !initialized {
                columns = (0..row.len())
                    .map(|index| InputColumn::new(format!("c{}", index + 1), DataType::Nothing))
                    .collect();
                initialized = true;
            } else if row.len() != columns.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    format!(
                        "message_pack row has {} columns, expected {}",
                        row.len(),
                        columns.len()
                    ),
                ));
            }
            for (column, value) in columns.iter_mut().zip(&row) {
                let candidate = infer_pack(value, 1)?;
                column.data_type = merge_messagepack_types(&column.data_type, &candidate)?;
            }
            rows += 1;
            if rows == config.preview_rows {
                break;
            }
        }
    }
    if columns.is_empty() {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            "Cannot extract table structure from empty message_pack input; specify it manually",
        ));
    }
    for column in &mut columns {
        column.data_type = finalize_messagepack_type(&column.data_type)?;
    }
    Ok(columns)
}

fn infer_pack(pack: &Pack, depth: usize) -> Result<DataType> {
    if depth > MAX_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "MessagePack schema exceeds the nesting limit",
        ));
    }
    Ok(match pack {
        Pack::Null => DataType::Nothing,
        Pack::Bool(_) => DataType::UInt8,
        Pack::UInt(_, width) => match width {
            IntWidth::W8 => DataType::UInt8,
            IntWidth::W16 => DataType::UInt16,
            IntWidth::W32 => DataType::UInt32,
            IntWidth::W64 => DataType::UInt64,
        },
        Pack::Int(_, width) => match width {
            IntWidth::W8 => DataType::Int8,
            IntWidth::W16 => DataType::Int16,
            IntWidth::W32 => DataType::Int32,
            IntWidth::W64 => DataType::Int64,
        },
        Pack::F32(_) => DataType::Float32,
        Pack::F64(_) => DataType::Float64,
        Pack::Str(_) | Pack::Bin(_) => DataType::String,
        Pack::Ext(UUID_EXT, _) => DataType::Uuid,
        Pack::Ext(other, _) => {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("MessagePack extension type {other} is not supported"),
            ));
        }
        Pack::Array(items) => {
            let mut types = items
                .iter()
                .map(|item| infer_pack(item, depth + 1))
                .collect::<Result<Vec<_>>>()?;
            let mut merged = DataType::Nothing;
            let mut homogeneous = true;
            for ty in &types {
                let Some(next) = merge_array_element(&merged, ty)? else {
                    homogeneous = false;
                    break;
                };
                merged = next;
            }
            if homogeneous {
                DataType::array(merged)
            } else {
                DataType::tuple(std::mem::take(&mut types), None)?
            }
        }
        Pack::Map(entries) => {
            // Keep empty maps unconstrained (`Nothing`) so a later row with non-string keys
            // still infers its actual key type; `finalize_messagepack_type` defaults remaining
            // `Nothing` keys to `String`.
            let mut key = DataType::Nothing;
            let mut value = DataType::Nothing;
            for (entry_key, entry_value) in entries {
                key = merge_messagepack_types(&key, &infer_pack(entry_key, depth + 1)?)?;
                value = merge_messagepack_types(&value, &infer_pack(entry_value, depth + 1)?)?;
            }
            DataType::map(key, value)?
        }
    })
}

fn merge_messagepack_numbers(current: &DataType, candidate: &DataType) -> Option<DataType> {
    match (current, candidate) {
        (DataType::Float32 | DataType::Float64, DataType::Int64 | DataType::UInt64)
        | (DataType::Int64 | DataType::UInt64, DataType::Float32 | DataType::Float64) => {
            Some(DataType::Float64)
        }
        _ => coordinator_types::least_supertype(
            &[current.clone(), candidate.clone()],
            coordinator_types::SupertypeMode::Strict,
        )
        .ok(),
    }
}

fn merge_array_element(current: &DataType, candidate: &DataType) -> Result<Option<DataType>> {
    if *current == DataType::Nothing {
        return Ok(Some(candidate.clone()));
    }
    if *candidate == DataType::Nothing || current == candidate {
        return Ok(Some(current.clone()));
    }
    if current.is_number() && candidate.is_number() {
        return Ok(merge_messagepack_numbers(current, candidate));
    }
    match (current, candidate) {
        (DataType::Array(current), DataType::Array(candidate)) => {
            merge_array_element(current, candidate).map(|ty| ty.map(DataType::array))
        }
        (DataType::Map(current), DataType::Map(candidate)) => {
            let Some(key) = merge_array_element(&current.key, &candidate.key)? else {
                return Ok(None);
            };
            let Some(value) = merge_array_element(&current.value, &candidate.value)? else {
                return Ok(None);
            };
            Ok(Some(DataType::map(key, value)?))
        }
        (DataType::Tuple(current), DataType::Tuple(candidate))
            if current.elements.len() == candidate.elements.len() =>
        {
            let mut merged = Vec::with_capacity(current.elements.len());
            for (left, right) in current.elements.iter().zip(&candidate.elements) {
                let Some(ty) = merge_array_element(left, right)? else {
                    return Ok(None);
                };
                merged.push(ty);
            }
            let names = if current.names == candidate.names {
                current.names.as_ref().map(|names| names.to_vec())
            } else {
                None
            };
            Ok(Some(DataType::tuple(merged, names)?))
        }
        _ => Ok(None),
    }
}

fn merge_messagepack_types(current: &DataType, candidate: &DataType) -> Result<DataType> {
    match (current, candidate) {
        (DataType::Nothing, _) => Ok(candidate.clone()),
        (_, DataType::Nothing) => Ok(current.clone()),
        (DataType::Float32, DataType::Int64 | DataType::UInt64)
        | (DataType::Int64 | DataType::UInt64, DataType::Float32) => Ok(DataType::Float64),
        (DataType::Array(current), DataType::Array(candidate)) => Ok(DataType::array(
            merge_messagepack_types(current, candidate)?,
        )),
        (DataType::Map(current), DataType::Map(candidate)) => Ok(DataType::map(
            merge_messagepack_types(&current.key, &candidate.key)?,
            merge_messagepack_types(&current.value, &candidate.value)?,
        )?),
        (DataType::Tuple(current), DataType::Tuple(candidate))
            if current.elements.len() == candidate.elements.len() =>
        {
            let names = if current.names == candidate.names {
                current.names.as_ref().map(|names| names.to_vec())
            } else {
                None
            };
            DataType::tuple(
                current
                    .elements
                    .iter()
                    .zip(&candidate.elements)
                    .map(|(current, candidate)| merge_messagepack_types(current, candidate))
                    .collect::<Result<Vec<_>>>()?,
                names,
            )
        }
        _ => merge_inferred(current, candidate),
    }
}

fn finalize_messagepack_type(ty: &DataType) -> Result<DataType> {
    match ty {
        DataType::Nothing => Ok(DataType::String.make_nullable()),
        DataType::Array(element) => Ok(DataType::array(finalize_messagepack_type(element)?)),
        DataType::Tuple(def) => DataType::tuple(
            def.elements
                .iter()
                .map(finalize_messagepack_type)
                .collect::<Result<Vec<_>>>()?,
            def.names.as_ref().map(|names| names.to_vec()),
        ),
        DataType::Map(def) => {
            let key = finalize_messagepack_type(&def.key)?
                .remove_nullable()
                .clone();
            DataType::map(key, finalize_messagepack_type(&def.value)?)
        }
        _ => Ok(ty.make_nullable()),
    }
}

/** Write bounded batches as one MessagePack array per row. */
pub fn write(batch: OutputBatch<'_>, options: &FormatOptions, out: &mut dyn Write) -> Result<()> {
    for column in batch.columns {
        check_output_depth(&column.data_type, 2)?;
    }
    for row in batch.rows {
        write_array_header(row.len(), out)?;
        for (column, value) in batch.columns.iter().zip(row) {
            write_value(
                &column.data_type,
                value,
                options.messagepack_uuid_format,
                out,
            )?;
        }
    }
    Ok(())
}

fn check_output_depth(ty: &DataType, depth: usize) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(Error::new(
            ErrorCode::TooDeepRecursion,
            "message_pack output type exceeds the nesting limit",
        ));
    }
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
            check_output_depth(inner, depth + 1)
        }
        DataType::SimpleAggregateFunction(signature) => {
            check_output_depth(&signature.args[0], depth + 1)
        }
        DataType::Array(element) => check_output_depth(element, depth + 1),
        DataType::Nested(def) | DataType::Tuple(def) => {
            for element in &def.elements {
                check_output_depth(element, depth + 1)?;
            }
            Ok(())
        }
        DataType::Map(def) => {
            check_output_depth(&def.key, depth + 1)?;
            check_output_depth(&def.value, depth + 1)
        }
        _ => Ok(()),
    }
}

fn write_array_header(length: usize, out: &mut dyn Write) -> Result<()> {
    let length = u32::try_from(length).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "MessagePack row has too many columns",
        )
    })?;
    encode::write_array_len(out, length)?;
    Ok(())
}

fn write_map_header(length: usize, out: &mut dyn Write) -> Result<()> {
    let length = u32::try_from(length).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "MessagePack map has too many entries",
        )
    })?;
    encode::write_map_len(out, length)?;
    Ok(())
}

fn write_bin(bytes: &[u8], out: &mut dyn Write) -> Result<()> {
    let length = u32::try_from(bytes.len()).map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "MessagePack binary value is too large",
        )
    })?;
    encode::write_bin_len(out, length)?;
    out.write_all(bytes)?;
    Ok(())
}

fn write_limbs(limbs: &[u64], out: &mut dyn Write) -> Result<()> {
    let mut bytes = Vec::with_capacity(limbs.len() * 8);
    for limb in limbs {
        bytes.extend_from_slice(&limb.to_le_bytes());
    }
    write_bin(&bytes, out)
}

fn write_value(
    ty: &DataType,
    value: &Value,
    uuid: MessagePackUuidFormat,
    out: &mut dyn Write,
) -> Result<()> {
    if value.is_null() {
        if ty.is_nullable_or_lc_nullable()
            || matches!(
                ty,
                DataType::Nothing | DataType::Variant(_) | DataType::Dynamic { .. }
            )
        {
            encode::write_nil(out)?;
            return Ok(());
        }
        return Err(mismatch(ty, value));
    }
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
            write_value(inner, value, uuid, out)
        }
        DataType::SimpleAggregateFunction(signature) => {
            write_value(&signature.args[0], value, uuid, out)
        }
        DataType::Nothing => {
            encode::write_nil(out)?;
            Ok(())
        }
        DataType::Bool | DataType::UInt8 => match value {
            Value::UInt64(value) => {
                encode::write_u8(out, *value as u8)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::UInt16 | DataType::Date => match value {
            Value::UInt64(value) => {
                encode::write_u16(out, *value as u16)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => match value {
            Value::UInt64(value) => {
                encode::write_u32(out, *value as u32)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::UInt64 => match value {
            Value::UInt64(value) => {
                encode::write_u64(out, *value)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Int8 | DataType::Enum8(_) => match value {
            Value::Int64(value) => {
                encode::write_i8(out, *value as i8)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Int16 | DataType::Enum16(_) => match value {
            Value::Int64(value) => {
                encode::write_i16(out, *value as i16)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Int32 | DataType::Date32 => match value {
            Value::Int64(value) => {
                encode::write_i32(out, *value as i32)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Int64 => match value {
            Value::Int64(value) => {
                encode::write_i64(out, *value)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::DateTime64(..) => match value {
            Value::Int64(value) => {
                encode::write_u64(out, *value as u64)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Float16 | DataType::Float32 => match value {
            Value::Float64(value) => {
                encode::write_f32(out, *value as f32)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Float64 => match value {
            Value::Float64(value) => {
                encode::write_f64(out, *value)?;
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::UInt128 | DataType::Int128 => match value {
            Value::UInt128(limbs) | Value::Int128(limbs) => write_limbs(limbs, out),
            _ => Err(mismatch(ty, value)),
        },
        DataType::UInt256 => match value {
            Value::UInt256(value) => write_limbs(&value.0, out),
            _ => Err(mismatch(ty, value)),
        },
        DataType::Int256 => match value {
            Value::Int256(value) => write_limbs(&value.0, out),
            _ => Err(mismatch(ty, value)),
        },
        DataType::Decimal { precision, .. } => {
            match (DecimalWidth::of_precision(*precision), value) {
                (DecimalWidth::W32, Value::Int64(value)) => {
                    encode::write_i32(out, *value as i32)?;
                    Ok(())
                }
                (DecimalWidth::W64, Value::Int64(value)) => {
                    encode::write_i64(out, *value)?;
                    Ok(())
                }
                (DecimalWidth::W128, Value::Int128(limbs)) => write_limbs(limbs, out),
                (DecimalWidth::W256, Value::Int256(value)) => write_limbs(&value.0, out),
                _ => Err(mismatch(ty, value)),
            }
        }
        DataType::String | DataType::FixedString(_) => match value {
            Value::String(bytes) => write_bin(bytes, out),
            _ => Err(mismatch(ty, value)),
        },
        DataType::Bitmap => match value {
            Value::Bitmap(bm) => {
                let mut raw = Vec::with_capacity(bm.encoded_len());
                bm.to_bytes(&mut raw);
                write_bin(&raw, out)
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::IPv6 => match value {
            Value::UInt128(limbs) => write_bin(&u128_from_limbs(*limbs).to_be_bytes(), out),
            _ => Err(mismatch(ty, value)),
        },
        DataType::Uuid => match value {
            Value::UInt128(limbs) => match uuid {
                MessagePackUuidFormat::Ext => {
                    encode::write_ext_meta(out, 16, UUID_EXT)?;
                    out.write_all(&u128_from_limbs(*limbs).to_be_bytes())?;
                    Ok(())
                }
                MessagePackUuidFormat::String => {
                    let mut text = Vec::new();
                    coordinator_types::write_text(
                        &DataType::Uuid,
                        value,
                        coordinator_types::TextStyle::Plain,
                        &mut text,
                    );
                    let text = std::str::from_utf8(&text).expect("UUID text is ASCII");
                    encode::write_str(out, text)?;
                    Ok(())
                }
            },
            _ => Err(mismatch(ty, value)),
        },
        DataType::Array(element) => match value {
            Value::Array(items) => {
                write_array_header(items.len(), out)?;
                for item in items.iter() {
                    write_value(element, item, uuid, out)?;
                }
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Nested(def) => match value {
            Value::Array(items) => {
                write_array_header(items.len(), out)?;
                let tuple = DataType::Tuple(def.clone());
                for item in items.iter() {
                    write_value(&tuple, item, uuid, out)?;
                }
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Tuple(def) => match value {
            Value::Tuple(items) if items.len() == def.elements.len() => {
                write_array_header(items.len(), out)?;
                for (ty, item) in def.elements.iter().zip(items.iter()) {
                    write_value(ty, item, uuid, out)?;
                }
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        DataType::Map(def) => match value {
            Value::Map(entries) => {
                write_map_header(entries.len(), out)?;
                for (key, value) in entries.iter() {
                    write_value(&def.key, key, uuid, out)?;
                    write_value(&def.value, value, uuid, out)?;
                }
                Ok(())
            }
            _ => Err(mismatch(ty, value)),
        },
        _ => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("message_pack output does not support {ty}"),
        )),
    }
}

mod encode {
    use super::*;

    macro_rules! encoder {
        ($name:ident($($arg:ident:$ty:ty),*)) => {
            pub fn $name(mut out: &mut dyn Write, $($arg:$ty),*) -> Result<()> {
                ::rmp::encode::$name(&mut out, $($arg),*).map_err(|encode_error| {
                    match encode_error {
                        ::rmp::encode::ValueWriteError::InvalidMarkerWrite(io_error)
                        | ::rmp::encode::ValueWriteError::InvalidDataWrite(io_error) => {
                            Error::from(io_error)
                        }
                    }
                })?;
                Ok(())
            }
        };
    }

    pub fn write_nil(mut out: &mut dyn Write) -> Result<()> {
        ::rmp::encode::write_nil(&mut out)?;
        Ok(())
    }

    encoder!(write_array_len(length: u32));
    encoder!(write_map_len(length: u32));
    encoder!(write_bin_len(length: u32));
    macro_rules! unsigned {
        ($name:ident($ty:ty)) => {
            pub fn $name(out: &mut dyn Write, value: $ty) -> Result<()> {
                write_uint(out, value as u64)
            }
        };
    }
    macro_rules! signed {
        ($name:ident($ty:ty)) => {
            pub fn $name(out: &mut dyn Write, value: $ty) -> Result<()> {
                write_sint(out, value as i64)
            }
        };
    }

    encoder!(write_uint(value: u64));
    encoder!(write_sint(value: i64));
    unsigned!(write_u8(u8));
    unsigned!(write_u16(u16));
    unsigned!(write_u32(u32));
    unsigned!(write_u64(u64));
    signed!(write_i8(i8));
    signed!(write_i16(i16));
    signed!(write_i32(i32));
    signed!(write_i64(i64));
    encoder!(write_f32(value: f32));
    encoder!(write_f64(value: f64));
    encoder!(write_ext_meta(length: u32, ty: i8));
    encoder!(write_str(text: &str));
}

fn mismatch(ty: &DataType, value: &Value) -> Error {
    Error::internal(format!(
        "Value {value:?} does not match MessagePack column type {ty}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::MessagePackUuidFormat;

    fn schema() -> InputSchema {
        vec![
            InputColumn::new("id", DataType::Int32),
            InputColumn::new("name", DataType::String.make_nullable()),
        ]
    }

    #[test]
    fn rows_resume_at_every_boundary_and_write_exact_bytes() {
        let data = [0x92, 0x01, 0xa3, b'o', b'n', b'e', 0x92, 0x02, 0xc0];
        for split in 0..=data.len() {
            let mut decoder =
                Decoder::new(schema(), InputConfig::default(), &FormatOptions::default()).unwrap();
            let mut rows = decoder.push(&data[..split], false).unwrap();
            rows.extend(
                decoder
                    .push(&data[split..], true)
                    .unwrap_or_else(|error| panic!("split {split}: {error}")),
            );
            assert_eq!(
                rows,
                [
                    vec![Value::Int64(1), Value::string("one")],
                    vec![Value::Int64(2), Value::Null],
                ],
                "split {split}"
            );
        }
        let rows = [
            vec![Value::Int64(1), Value::string("one")],
            vec![Value::Int64(2), Value::Null],
        ];
        let mut out = Vec::new();
        write(
            OutputBatch::new(&schema(), &rows).unwrap(),
            &FormatOptions::default(),
            &mut out,
        )
        .unwrap();
        assert_eq!(out, [0x92, 1, 0xc4, 3, b'o', b'n', b'e', 0x92, 2, 0xc0]);
    }

    #[test]
    fn uuid_modes_and_nested_values_round_trip() {
        let columns = vec![
            InputColumn::new("uuid", DataType::Uuid),
            InputColumn::new("a", DataType::array(DataType::UInt16)),
            InputColumn::new(
                "m",
                DataType::map(DataType::String, DataType::UInt8).unwrap(),
            ),
        ];
        let rows = vec![vec![
            Value::from_u128(0x0011_2233_4455_6677_8899_aabb_ccdd_eeff),
            Value::Array(vec![Value::UInt64(1), Value::UInt64(2)].into()),
            Value::Map(vec![(Value::string("x"), Value::UInt64(3))].into()),
        ]];
        for mode in [MessagePackUuidFormat::Ext, MessagePackUuidFormat::String] {
            let options = FormatOptions {
                messagepack_uuid_format: mode,
                ..FormatOptions::default()
            };
            let mut bytes = Vec::new();
            write(
                OutputBatch::new(&columns, &rows).unwrap(),
                &options,
                &mut bytes,
            )
            .unwrap();
            let mut decoder =
                Decoder::new(columns.clone(), InputConfig::default(), &options).unwrap();
            assert_eq!(decoder.push(&bytes, true).unwrap(), rows);
        }
    }

    #[test]
    fn malformed_and_truncated_rows_have_distinct_codes() {
        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::UInt8)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder.push(&[0xc1], false).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::UInt8)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder.push(&[0x91, 0xcc], true).unwrap_err().error_code(),
            ErrorCode::AttemptToReadAfterEof
        );
    }

    #[test]
    fn nested_rows_split_and_truncate_at_every_byte() {
        let data = include_bytes!("../../coordinator/tests/golden/formats/python_nested.msgpack");
        let schema = vec![
            InputColumn::new("a", DataType::array(DataType::UInt8)),
            InputColumn::new(
                "m",
                DataType::map(DataType::String, DataType::UInt8).unwrap(),
            ),
            InputColumn::new("bytes", DataType::String),
        ];
        for split in 0..=data.len() {
            let mut decoder = Decoder::new(
                schema.clone(),
                InputConfig::default(),
                &FormatOptions::default(),
            )
            .unwrap();
            let mut rows = decoder.push(&data[..split], false).unwrap();
            rows.extend(
                decoder
                    .push(&data[split..], true)
                    .unwrap_or_else(|error| panic!("split {split}: {error}")),
            );
            assert_eq!(rows.len(), 1, "split {split}");
        }
        for length in 1..data.len() {
            let mut decoder = Decoder::new(
                schema.clone(),
                InputConfig::default(),
                &FormatOptions::default(),
            )
            .unwrap();
            let error = decoder.push(&data[..length], true).unwrap_err();
            assert_eq!(
                error.error_code(),
                ErrorCode::AttemptToReadAfterEof,
                "prefix {length}: {error}"
            );
        }
        for data in [&b"\xdc\0\x01"[..], &b"\xdd\0\0\0\x01"[..]] {
            let mut decoder = Decoder::new(
                schema.clone(),
                InputConfig::default(),
                &FormatOptions::default(),
            )
            .unwrap();
            assert_eq!(
                decoder.push(data, true).unwrap_err().error_code(),
                ErrorCode::AttemptToReadAfterEof
            );
        }
    }

    #[test]
    fn integer_boundaries_are_checked_instead_of_wrapped() {
        for (ty, data) in [
            (DataType::UInt8, &b"\x91\xcd\x01\x00"[..]),
            (DataType::UInt8, &b"\x91\xff"[..]),
            (DataType::Int8, &b"\x91\xcc\x80"[..]),
            (DataType::Int8, &b"\x91\xd1\xff\x7f"[..]),
            (DataType::Int64, &b"\x91\xcf\x80\0\0\0\0\0\0\0"[..]),
            (DataType::Bool, &b"\x91\x02"[..]),
            (
                DataType::from_name("Decimal(8, 2)").unwrap(),
                &b"\x91\xcf\x80\0\0\0\0\0\0\0"[..],
            ),
        ] {
            let mut decoder = Decoder::new(
                vec![InputColumn::new("x", ty)],
                InputConfig::default(),
                &FormatOptions::default(),
            )
            .unwrap();
            assert_eq!(
                decoder.push(data, true).unwrap_err().error_code(),
                ErrorCode::CannotConvertType,
                "{data:02x?}"
            );
        }
        for (ty, data, expected) in [
            (DataType::Int8, &b"\x91\xd0\x80"[..], Value::Int64(-128)),
            (
                DataType::Int64,
                &b"\x91\xd3\x80\0\0\0\0\0\0\0"[..],
                Value::Int64(i64::MIN),
            ),
            (
                DataType::UInt64,
                &b"\x91\xcf\xff\xff\xff\xff\xff\xff\xff\xff"[..],
                Value::UInt64(u64::MAX),
            ),
        ] {
            let mut decoder = Decoder::new(
                vec![InputColumn::new("x", ty)],
                InputConfig::default(),
                &FormatOptions::default(),
            )
            .unwrap();
            assert_eq!(decoder.push(data, true).unwrap(), [[expected]]);
        }
    }

    #[test]
    fn push_next_does_not_validate_the_following_row() {
        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::UInt8)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder.push_next(&[0x91, 1, 0xc1], false).unwrap(),
            (Some(vec![Value::UInt64(1)]), 3)
        );
        assert_eq!(
            decoder.push_next(&[], false).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn inference_merges_integer_widths_inside_arrays() {
        let schema = infer_schema(
            &mut std::io::Cursor::new([0x91, 0x92, 1, 2, 0x91, 0x92, 1, 0xcd, 1, 0]),
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(schema[0].data_type.to_string(), "Array(Nullable(UInt16))");
    }

    #[test]
    fn output_depth_is_checked_before_any_bytes() {
        let mut allowed = DataType::UInt8;
        for _ in 0..MAX_DEPTH - 2 {
            allowed = DataType::array(allowed);
        }
        let columns = [InputColumn::new("x", allowed)];
        let rows: Vec<Row> = Vec::new();
        write(
            OutputBatch::new(&columns, &rows).unwrap(),
            &FormatOptions::default(),
            &mut Vec::new(),
        )
        .unwrap();

        let mut data_type = DataType::UInt8;
        for _ in 0..=MAX_DEPTH {
            data_type = DataType::array(data_type);
        }
        let columns = [InputColumn::new("x", data_type)];
        let mut out = Vec::new();
        let error = write(
            OutputBatch::new(&columns, &rows).unwrap(),
            &FormatOptions::default(),
            &mut out,
        )
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::TooDeepRecursion);
        assert!(out.is_empty());
    }

    #[test]
    fn small_records_share_chunks_without_losing_suffixes() {
        let data = [0x91, 1, 0x91, 2, 0x91, 3];
        let schema = vec![InputColumn::new("x", DataType::UInt8)];
        let config = InputConfig {
            max_record_bytes: 2,
            ..InputConfig::default()
        };
        let mut decoder = Decoder::new(schema.clone(), config, &FormatOptions::default()).unwrap();
        assert_eq!(
            decoder.push(&data, true).unwrap(),
            [
                vec![Value::UInt64(1)],
                vec![Value::UInt64(2)],
                vec![Value::UInt64(3)],
            ]
        );

        let mut decoder = Decoder::new(schema, config, &FormatOptions::default()).unwrap();
        let mut rows = Vec::new();
        let mut offset = 0;
        loop {
            let (row, consumed) = decoder.push_next(&data[offset..], false).unwrap();
            offset += consumed;
            let Some(row) = row else {
                break;
            };
            rows.push(row);
        }
        assert_eq!(offset, data.len());
        assert_eq!(rows.len(), 3);

        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::UInt8)],
            InputConfig {
                max_record_bytes: 1,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder.push(&[0x91, 1], true).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn many_rows_and_large_values_use_incremental_framing() {
        let data: Vec<u8> = (0..10_000).flat_map(|_| [0x91, 1]).collect();
        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::UInt8)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(decoder.push(&data, true).unwrap().len(), 10_000);

        let mut data = vec![0x91, 0xc5, 0x10, 0x00];
        data.resize(4 + 4_096, b'x');
        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::String)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        let mut rows = Vec::new();
        for byte in data {
            if let (Some(row), _) = decoder.push_next(&[byte], false).unwrap() {
                rows.push(row);
            }
        }
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_bytes().unwrap().len(), 4_096);
    }

    #[test]
    fn negative_datetime64_round_trips_its_unsigned_bits() {
        let columns = [InputColumn::new("dt", DataType::DateTime64(3, None))];
        let rows = [vec![Value::Int64(-123_456)]];
        let mut data = Vec::new();
        write(
            OutputBatch::new(&columns, &rows).unwrap(),
            &FormatOptions::default(),
            &mut data,
        )
        .unwrap();
        let mut decoder = Decoder::new(
            columns.to_vec(),
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(decoder.push(&data, true).unwrap(), rows);
    }

    #[test]
    fn empty_maps_have_a_usable_inferred_type() {
        let schema = infer_schema(
            &mut std::io::Cursor::new([0x91, 0x80]),
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            schema[0].data_type.to_string(),
            "Map(String, Nullable(String))"
        );
    }

    #[test]
    fn empty_map_before_integer_keyed_map_infers_and_decodes() {
        // Row 1: [{}], Row 2: [{1: "a"}]
        let data = [0x91, 0x80, 0x91, 0x81, 0x01, 0xa1, b'a'];
        let schema = infer_schema(
            &mut std::io::Cursor::new(data),
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            schema[0].data_type.to_string(),
            "Map(UInt8, Nullable(String))"
        );
        let mut decoder =
            Decoder::new(schema, InputConfig::default(), &FormatOptions::default()).unwrap();
        assert_eq!(
            decoder.push(&data, true).unwrap(),
            [
                vec![Value::Map(Vec::new().into())],
                vec![Value::Map(
                    vec![(Value::UInt64(1), Value::string("a"))].into()
                )],
            ]
        );
    }

    #[test]
    fn float_widening_and_integer_to_float_infer_and_decode() {
        let mut data = Vec::new();
        // Row 1: [1_u8, 1.5_f32, -10_000_000_000_i64]
        encode::write_array_len(&mut data, 3).unwrap();
        encode::write_u8(&mut data, 1).unwrap();
        encode::write_f32(&mut data, 1.5).unwrap();
        encode::write_i64(&mut data, -10_000_000_000).unwrap();
        // Row 2: [2.5_f32, 2.5_f64, 3.25_f32]
        encode::write_array_len(&mut data, 3).unwrap();
        encode::write_f32(&mut data, 2.5).unwrap();
        encode::write_f64(&mut data, 2.5).unwrap();
        encode::write_f32(&mut data, 3.25).unwrap();

        let schema = infer_schema(
            &mut std::io::Cursor::new(&data),
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(schema[0].data_type.to_string(), "Nullable(Float32)");
        assert_eq!(schema[1].data_type.to_string(), "Nullable(Float64)");
        assert_eq!(schema[2].data_type.to_string(), "Nullable(Float64)");

        let mut decoder =
            Decoder::new(schema, InputConfig::default(), &FormatOptions::default()).unwrap();
        assert_eq!(
            decoder.push(&data, true).unwrap(),
            [
                vec![
                    Value::Float64(1.0),
                    Value::Float64(1.5),
                    Value::Float64(-10_000_000_000.0),
                ],
                vec![
                    Value::Float64(2.5),
                    Value::Float64(2.5),
                    Value::Float64(3.25),
                ],
            ]
        );

        // Explicit Float32 column also accepts f64 payloads (e.g. from dynamic languages).
        let mut f64_row = Vec::new();
        encode::write_array_len(&mut f64_row, 1).unwrap();
        encode::write_f64(&mut f64_row, 1.25).unwrap();
        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::Float32)],
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder.push(&f64_row, true).unwrap(),
            [vec![Value::Float64(1.25)]]
        );
    }

    #[test]
    fn mixed_arrays_and_nested_maps_or_tuples_infer_and_decode() {
        // Row 1: [[10_000_000_000_i64, 1.5_f64], [u64::MAX, -1_i8], [{"k": 10_000_000_000_i64}], [[1_u8, "a"]]]
        // Row 2: [[2.5_f32], [u64::MAX, -2_i8], [{"k": 1.5_f64}], [[256_u16, "b"]]]
        let mut data = Vec::new();
        encode::write_array_len(&mut data, 4).unwrap();
        encode::write_array_len(&mut data, 2).unwrap();
        encode::write_i64(&mut data, 10_000_000_000).unwrap();
        encode::write_f64(&mut data, 1.5).unwrap();
        encode::write_array_len(&mut data, 2).unwrap();
        encode::write_u64(&mut data, u64::MAX).unwrap();
        encode::write_i8(&mut data, -1).unwrap();
        encode::write_array_len(&mut data, 1).unwrap();
        encode::write_map_len(&mut data, 1).unwrap();
        encode::write_str(&mut data, "k").unwrap();
        encode::write_i64(&mut data, 10_000_000_000).unwrap();
        encode::write_array_len(&mut data, 1).unwrap();
        encode::write_array_len(&mut data, 2).unwrap();
        encode::write_u8(&mut data, 1).unwrap();
        encode::write_str(&mut data, "a").unwrap();

        encode::write_array_len(&mut data, 4).unwrap();
        encode::write_array_len(&mut data, 1).unwrap();
        encode::write_f32(&mut data, 2.5).unwrap();
        encode::write_array_len(&mut data, 2).unwrap();
        encode::write_u64(&mut data, u64::MAX).unwrap();
        encode::write_i8(&mut data, -2).unwrap();
        encode::write_array_len(&mut data, 1).unwrap();
        encode::write_map_len(&mut data, 1).unwrap();
        encode::write_str(&mut data, "k").unwrap();
        encode::write_f64(&mut data, 1.5).unwrap();
        encode::write_array_len(&mut data, 1).unwrap();
        encode::write_array_len(&mut data, 2).unwrap();
        encode::write_u16(&mut data, 256).unwrap();
        encode::write_str(&mut data, "b").unwrap();

        let schema = infer_schema(
            &mut std::io::Cursor::new(&data),
            InputConfig::default(),
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(schema[0].data_type.to_string(), "Array(Nullable(Float64))");
        assert_eq!(
            schema[1].data_type.to_string(),
            "Tuple(Nullable(UInt64), Nullable(Int8))"
        );
        assert_eq!(
            schema[2].data_type.to_string(),
            "Array(Map(String, Nullable(Float64)))"
        );
        assert_eq!(
            schema[3].data_type.to_string(),
            "Array(Tuple(Nullable(UInt16), Nullable(String)))"
        );

        let mut decoder =
            Decoder::new(schema, InputConfig::default(), &FormatOptions::default()).unwrap();
        let rows = decoder.push(&data, true).unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn declared_lengths_depth_and_record_size_are_bounded() {
        let schema = vec![InputColumn::new("x", DataType::array(DataType::UInt8))];
        let mut decoder = Decoder::new(
            schema.clone(),
            InputConfig {
                max_record_bytes: 8,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder
                .push(&[0x91, 0xdd, 0xff, 0xff, 0xff, 0xff, 0, 0, 0], false)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );

        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::String)],
            InputConfig {
                max_record_bytes: 4,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder
                .push(&[0x91, 0xc5, 0, 100, 1, 2, 3, 4, 5, 6], false)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );

        let mut decoder = Decoder::new(
            vec![InputColumn::new("x", DataType::UInt8)],
            InputConfig {
                max_record_bytes: 8,
                ..InputConfig::default()
            },
            &FormatOptions::default(),
        )
        .unwrap();
        assert_eq!(
            decoder
                .push(&[0x91, 1, 0x91, 0xdd, 0xff, 0xff, 0xff, 0xff], false)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );

        let deep = vec![0x91; MAX_DEPTH + 2];
        let mut decoder =
            Decoder::new(schema, InputConfig::default(), &FormatOptions::default()).unwrap();
        assert_eq!(
            decoder.push(&deep, false).unwrap_err().error_code(),
            ErrorCode::TooDeepRecursion
        );
    }
}
