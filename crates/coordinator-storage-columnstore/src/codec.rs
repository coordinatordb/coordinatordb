/*!
 * Column `CODEC(...)` validation and per-stream encoding plans for `ColumnStore`.
 *
 * Supports three composable stages:
 * - **Stage A (transforms, 0..=8):** `DELTA`, `DOUBLEDELTA`, `GORILLA`, `T64`.
 * - **Stage B (structural codecs, 0..=1, or `DICT, FSST`):** `DICT`, `FSST`, `RLE`,
 *   `BITPACK`, `ALP`.
 * - **Stage C (outer entropy compressor, 0..=1, terminal):** `NONE`, `LZ4`,
 *   `ZSTD[(level)]`, `ZSTD_DICT[(level)]`.
 */

use coordinator_blocks::{
    BitPackMode, Method, NumericStream, StringPackMode, Transform, TransformKind,
};
use coordinator_catalog::TableDef;
use coordinator_fileformat::value_codec::fixed_size;
use coordinator_sql::CodecSpec;
use coordinator_types::{DataType, Error, ErrorCode, Result};

/** Explicit dense structural codec selected for one stream. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StructuralCodec {
    /** No explicit structural codec; use transforms / auto-packing / outer codec. */
    None,
    /** Explicit `Method::StringPacked` with the chosen sub-mode. */
    StringPacked(StringPackMode),
    /** Explicit `Method::Rle` for fixed-width elements of `elem_width` bytes. */
    Rle { elem_width: usize },
    /** Explicit `Method::BitPacked` for integer-backed elements of `elem_width` bytes. */
    BitPacked {
        elem_width: usize,
        signed: bool,
        mode: BitPackMode,
    },
    /** Explicit `Method::Alp` for `Float32` (`4`) or `Float64` (`8`). */
    Alp { elem_width: usize },
}

/** Complete per-stream encoding plan executed by `BlockFile`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamCodecPlan {
    /** Automatic numeric / null-map packer active when no explicit column codec overrides it. */
    pub auto_numeric: Option<NumericStream>,
    /** Automatic `StringPacked` packing active on default LZ4 string streams. */
    pub auto_string: bool,
    /** Optional Stage A byte transforms applied before the inner block. */
    pub transforms: Vec<Transform>,
    /** Optional Stage B structural block codec. */
    pub structural: StructuralCodec,
    /** Stage C outer entropy compressor (`None`, `Lz4`, `Zstd`, or `ZstdDict`). */
    pub outer: Method,
    /** Compression level for `Zstd` / `ZstdDict`. */
    pub level: i32,
    /** Whether blocks written to this stream must be cut strictly on whole-string boundaries. */
    pub whole_string_blocks: bool,
}

impl StreamCodecPlan {
    /** Plain block codec without automatic packing or structural codecs. */
    pub(crate) fn plain(outer: Method, level: i32) -> Self {
        Self {
            auto_numeric: None,
            auto_string: false,
            transforms: Vec::new(),
            structural: StructuralCodec::None,
            outer,
            level,
            whole_string_blocks: false,
        }
    }

    /** Whether this stream uses `Method::ZstdDict` and therefore needs dictionary training. */
    pub(crate) fn uses_zstd_dict(&self) -> bool {
        self.outer == Method::ZstdDict
    }

    /** Byte alignment required when splitting uncompressed buffers into compression blocks. */
    pub(crate) fn block_alignment(&self) -> usize {
        if let Some(first) = self.transforms.first() {
            return first.width as usize;
        }
        match self.structural {
            StructuralCodec::Rle { elem_width }
            | StructuralCodec::BitPacked { elem_width, .. }
            | StructuralCodec::Alp { elem_width } => elem_width,
            StructuralCodec::StringPacked(_) | StructuralCodec::None => {
                self.auto_numeric.map_or(1, NumericStream::elem_width)
            }
        }
    }
}

/** Map a scalar physical type to its automatic `NumericStream` classification, if eligible. */
pub(crate) fn numeric_stream_for_type(ty: &DataType) -> Option<NumericStream> {
    match ty {
        DataType::Bool | DataType::Int8 | DataType::UInt8 | DataType::Enum8(_) => {
            Some(NumericStream::Integer8)
        }
        DataType::Int16 | DataType::UInt16 | DataType::Date | DataType::Enum16(_) => {
            Some(NumericStream::Integer16)
        }
        DataType::Int32
        | DataType::UInt32
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::Time
        | DataType::IPv4 => Some(NumericStream::Integer32),
        DataType::Int64
        | DataType::UInt64
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_) => Some(NumericStream::Integer64),
        DataType::Decimal { .. } => match fixed_size(ty) {
            Some(4) => Some(NumericStream::Integer32),
            Some(8) => Some(NumericStream::Integer64),
            _ => None,
        },
        DataType::Float32 => Some(NumericStream::Float32),
        DataType::Float64 => Some(NumericStream::Float64),
        _ => None,
    }
}

/** Classify each stream of `ty` (in `coordinator_columns::streams` order) by its leaf type. */
#[derive(Debug, Clone, PartialEq, Eq)]
enum StreamLeaf {
    NullMap,
    ArraySize,
    VariantDiscr,
    QBitPlane,
    Leaf(DataType),
}

fn collect_stream_leaves(ty: &DataType, out: &mut Vec<StreamLeaf>) {
    match ty {
        DataType::SimpleAggregateFunction(sig) => collect_stream_leaves(&sig.args[0], out),
        DataType::Nullable(inner) => {
            out.push(StreamLeaf::NullMap);
            collect_stream_leaves(inner, out);
        }
        DataType::Array(element) => {
            out.push(StreamLeaf::ArraySize);
            collect_stream_leaves(element, out);
        }
        DataType::Map(def) => {
            out.push(StreamLeaf::ArraySize);
            collect_stream_leaves(&def.key, out);
            collect_stream_leaves(&def.value, out);
        }
        DataType::Tuple(def) if !def.elements.is_empty() => {
            for element in &def.elements {
                collect_stream_leaves(element, out);
            }
        }
        DataType::Variant(def) => {
            out.push(StreamLeaf::VariantDiscr);
            for member in &def.members {
                collect_stream_leaves(member, out);
            }
        }
        DataType::QBit(def) => {
            let planes = (def.element_bits() as usize)
                * (def.dimension as usize / def.stride.max(1) as usize);
            for _ in 0..planes {
                out.push(StreamLeaf::QBitPlane);
            }
        }
        DataType::Geo(_) | DataType::Nested(_) => {
            collect_stream_leaves(&ty.storage_type(), out);
        }
        other => out.push(StreamLeaf::Leaf(other.clone())),
    }
}

/**
 * Build the default (no explicit `CODEC(...)`) encoding plan for every stream of `ty`.
 *
 * # Returns
 *
 * One [`StreamCodecPlan`] per stream in `coordinator_columns::streams(ty)` order.
 */
pub(crate) fn default_column_stream_plans(ty: &DataType) -> Vec<StreamCodecPlan> {
    let mut leaves = Vec::new();
    collect_stream_leaves(ty, &mut leaves);
    leaves
        .into_iter()
        .map(|leaf| match leaf {
            StreamLeaf::NullMap => StreamCodecPlan {
                auto_numeric: Some(NumericStream::NullMap),
                auto_string: false,
                transforms: Vec::new(),
                structural: StructuralCodec::None,
                outer: Method::Lz4,
                level: 3,
                whole_string_blocks: false,
            },
            StreamLeaf::ArraySize => StreamCodecPlan {
                auto_numeric: Some(NumericStream::Integer64),
                auto_string: false,
                transforms: Vec::new(),
                structural: StructuralCodec::None,
                outer: Method::Lz4,
                level: 3,
                whole_string_blocks: false,
            },
            StreamLeaf::VariantDiscr => StreamCodecPlan {
                auto_numeric: Some(NumericStream::Integer8),
                auto_string: false,
                transforms: Vec::new(),
                structural: StructuralCodec::None,
                outer: Method::Lz4,
                level: 3,
                whole_string_blocks: false,
            },
            StreamLeaf::QBitPlane => StreamCodecPlan::plain(Method::Lz4, 3),
            StreamLeaf::Leaf(DataType::String) => StreamCodecPlan {
                auto_numeric: None,
                auto_string: true,
                transforms: Vec::new(),
                structural: StructuralCodec::None,
                outer: Method::Lz4,
                level: 3,
                whole_string_blocks: true,
            },
            StreamLeaf::Leaf(leaf_ty) => StreamCodecPlan {
                auto_numeric: numeric_stream_for_type(&leaf_ty),
                auto_string: false,
                transforms: Vec::new(),
                structural: StructuralCodec::None,
                outer: Method::Lz4,
                level: 3,
                whole_string_blocks: false,
            },
        })
        .collect()
}

/**
 * Build per-stream encoding plans for a part-level `TTL ... RECOMPRESS CODEC(...)` override.
 *
 * Null maps keep lightweight RLE unless the target codec is `NONE`, while value streams use
 * the requested lifecycle codec (`NONE`, `LZ4`, `ZSTD`, or `ZSTD_DICT`).
 */
pub(crate) fn lifecycle_column_stream_plans(
    ty: &DataType,
    method: Method,
    level: i32,
) -> Vec<StreamCodecPlan> {
    let mut leaves = Vec::new();
    collect_stream_leaves(ty, &mut leaves);
    leaves
        .into_iter()
        .map(|leaf| match leaf {
            StreamLeaf::NullMap if method != Method::None => StreamCodecPlan {
                auto_numeric: Some(NumericStream::NullMap),
                auto_string: false,
                transforms: Vec::new(),
                structural: StructuralCodec::None,
                outer: if method == Method::ZstdDict {
                    Method::Zstd
                } else {
                    method
                },
                level,
                whole_string_blocks: false,
            },
            _ => StreamCodecPlan::plain(method, level),
        })
        .collect()
}

/** Whether `ty` is an integer-backed fixed-width type eligible for `BITPACK` (`1..=8` bytes). */
fn bitpack_type_info(ty: &DataType) -> Option<(usize, bool)> {
    match ty {
        DataType::Bool | DataType::UInt8 => Some((1, false)),
        DataType::Int8 | DataType::Enum8(_) => Some((1, true)),
        DataType::UInt16 | DataType::Date => Some((2, false)),
        DataType::Int16 | DataType::Enum16(_) => Some((2, true)),
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => Some((4, false)),
        DataType::Int32 | DataType::Date32 | DataType::Time => Some((4, true)),
        DataType::UInt64 => Some((8, false)),
        DataType::Int64
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_) => Some((8, true)),
        DataType::Decimal { .. } => match fixed_size(ty) {
            Some(4) => Some((4, true)),
            Some(8) => Some((8, true)),
            _ => None,
        },
        _ => None,
    }
}

/** Unwrap any `SimpleAggregateFunction` wrappers to the underlying stored type. */
fn unwrap_simple_agg(mut ty: &DataType) -> &DataType {
    while let DataType::SimpleAggregateFunction(sig) = ty {
        ty = &sig.args[0];
    }
    ty
}

/** Whether `ty` is a single-stream fixed-width non-float scalar eligible for `DELTA` / `DOUBLEDELTA` / `T64`. */
fn integer_transform_width(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::Float16
        | DataType::BFloat16
        | DataType::Float32
        | DataType::Float64
        | DataType::FixedString(_)
        | DataType::String
        | DataType::LowCardinality(_)
        | DataType::Tuple(_)
        | DataType::Geo(_)
        | DataType::SimpleAggregateFunction(_) => None,
        _ => fixed_size(ty).filter(|w| matches!(w, 1 | 2 | 4 | 8 | 16)),
    }
}

/** Whether `ty` is a single-stream fixed-width scalar eligible for `RLE` (`width in {1, 2, 4, 8, 16}`). */
fn rle_width(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::LowCardinality(_)
        | DataType::Tuple(_)
        | DataType::Geo(_)
        | DataType::SimpleAggregateFunction(_) => None,
        _ => fixed_size(ty).filter(|w| matches!(w, 1 | 2 | 4 | 8 | 16)),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedStage {
    Transform(TransformKind),
    Dict,
    Fsst,
    Rle,
    BitPack,
    Alp,
    Outer(Method, i32),
}

fn parse_stage(spec: &CodecSpec) -> Result<ParsedStage> {
    let upper = spec.name.to_ascii_uppercase();
    match upper.as_str() {
        "DELTA" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Transform(TransformKind::Delta))
        }
        "DOUBLEDELTA" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Transform(TransformKind::DoubleDelta))
        }
        "GORILLA" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Transform(TransformKind::Gorilla))
        }
        "T64" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Transform(TransformKind::T64))
        }
        "DICT" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Dict)
        }
        "FSST" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Fsst)
        }
        "RLE" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Rle)
        }
        "BITPACK" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::BitPack)
        }
        "ALP" => {
            reject_args(&spec.name, &spec.args)?;
            Ok(ParsedStage::Alp)
        }
        "NONE" | "LZ4" | "ZSTD" | "ZSTD_DICT" => {
            let block = crate::ttl::codec(spec)?;
            Ok(ParsedStage::Outer(block.method, block.level))
        }
        _ => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("unsupported column codec {}", spec.name),
        )),
    }
}

fn reject_args(name: &str, args: &[coordinator_sql::Literal]) -> Result<()> {
    if args.is_empty() {
        Ok(())
    } else {
        Err(invalid(format!("{name} takes no arguments")))
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidDefinition, message.into())
}

/**
 * Validate a column's `CODEC(...)` specification against its declared `DataType` and resolve
 * per-stream [`StreamCodecPlan`]s in `coordinator_columns::streams(ty)` order.
 *
 * # Errors
 *
 * * `UNSUPPORTED_FEATURE` for an unknown codec name.
 * * `INVALID_DEFINITION` for empty chains, invalid ordering, duplicate structural codecs,
 *   unsupported argument counts/ranges, or incompatible column data types.
 */
pub(crate) fn validate_and_resolve_column_codec(
    ty: &DataType,
    specs: &[CodecSpec],
) -> Result<Vec<StreamCodecPlan>> {
    if specs.is_empty() {
        return Err(invalid("CODEC(...) requires at least one codec"));
    }

    let mut parsed = Vec::with_capacity(specs.len());
    for spec in specs {
        parsed.push(parse_stage(spec)?);
    }

    // Separate optional terminal Stage C outer codec.
    let mut outer: Option<(Method, i32)> = None;
    for (idx, stage) in parsed.iter().enumerate() {
        if let ParsedStage::Outer(method, level) = *stage {
            if idx + 1 != parsed.len() {
                return Err(invalid(
                    "outer compression codec (NONE, LZ4, ZSTD, ZSTD_DICT) must be last in CODEC(...)",
                ));
            }
            outer = Some((method, level));
        }
    }
    let prefix = if outer.is_some() {
        &parsed[..parsed.len() - 1]
    } else {
        &parsed[..]
    };

    // Split prefix into leading Stage A transforms and trailing Stage B structural codecs.
    let first_non_transform = prefix
        .iter()
        .position(|s| !matches!(s, ParsedStage::Transform(_)))
        .unwrap_or(prefix.len());
    let stage_a = &prefix[..first_non_transform];
    let stage_b = &prefix[first_non_transform..];

    if stage_b
        .iter()
        .any(|s| matches!(s, ParsedStage::Transform(_)))
    {
        return Err(invalid(
            "transforms (DELTA, DOUBLEDELTA, GORILLA, T64) must precede structural codecs",
        ));
    }
    if stage_a.len() > 8 {
        return Err(invalid("a codec chain supports at most 8 transforms"));
    }
    if !stage_a.is_empty() && stage_b.is_empty() && outer.is_none() {
        return Err(invalid(
            "transform codecs require a structural or outer compression codec",
        ));
    }

    let mut leaves = Vec::new();
    collect_stream_leaves(ty, &mut leaves);

    // Pure Stage C: valid on ALL column types.
    if stage_a.is_empty() && stage_b.is_empty() {
        let (method, level) = outer.expect("non-empty specs");
        return Ok(leaves
            .into_iter()
            .map(|leaf| match leaf {
                StreamLeaf::NullMap if method != Method::None => StreamCodecPlan {
                    auto_numeric: Some(NumericStream::NullMap),
                    auto_string: false,
                    transforms: Vec::new(),
                    structural: StructuralCodec::None,
                    outer: if method == Method::ZstdDict {
                        Method::Zstd
                    } else {
                        method
                    },
                    level,
                    whole_string_blocks: false,
                },
                _ => StreamCodecPlan::plain(method, level),
            })
            .collect());
    }

    let (outer_method, outer_level) = outer.unwrap_or((Method::None, 0));
    let base = unwrap_simple_agg(ty).remove_nullable();

    // Check Stage B structural codecs.
    match stage_b {
        [] => {
            // Stage A + Stage C on fixed-width scalar (or Nullable thereof).
            let transforms = validate_transforms(ty, base, stage_a)?;
            Ok(leaves
                .into_iter()
                .map(|leaf| match leaf {
                    StreamLeaf::NullMap => null_stream_plan(outer_method, outer_level),
                    _ => StreamCodecPlan {
                        auto_numeric: None,
                        auto_string: false,
                        transforms: transforms.clone(),
                        structural: StructuralCodec::None,
                        outer: outer_method,
                        level: outer_level,
                        whole_string_blocks: false,
                    },
                })
                .collect())
        }
        [ParsedStage::Dict] | [ParsedStage::Fsst] | [ParsedStage::Dict, ParsedStage::Fsst] => {
            if !stage_a.is_empty() {
                return Err(invalid(
                    "string structural codecs (DICT, FSST) cannot follow numeric transforms",
                ));
            }
            let has_string_leaf = leaves
                .iter()
                .any(|leaf| matches!(leaf, StreamLeaf::Leaf(DataType::String)));
            if !has_string_leaf {
                return Err(invalid(format!(
                    "string codec requires String, Nullable(String), or a composite containing String, not {ty}"
                )));
            }
            let mode = match stage_b {
                [ParsedStage::Dict] => StringPackMode::ForceDict,
                [ParsedStage::Fsst] => StringPackMode::ForceFsst,
                [ParsedStage::Dict, ParsedStage::Fsst] => StringPackMode::ForceDictFsst,
                _ => unreachable!(),
            };
            Ok(leaves
                .into_iter()
                .map(|leaf| match leaf {
                    StreamLeaf::NullMap => null_stream_plan(outer_method, outer_level),
                    StreamLeaf::Leaf(DataType::String) => StreamCodecPlan {
                        auto_numeric: None,
                        auto_string: false,
                        transforms: Vec::new(),
                        structural: StructuralCodec::StringPacked(mode),
                        outer: outer_method,
                        level: outer_level,
                        whole_string_blocks: true,
                    },
                    _ => StreamCodecPlan::plain(
                        if outer_method == Method::None {
                            Method::Lz4
                        } else {
                            outer_method
                        },
                        outer_level,
                    ),
                })
                .collect())
        }
        [ParsedStage::Rle] => {
            let Some(elem_width) = rle_width(base) else {
                return Err(invalid(format!(
                    "RLE codec requires a fixed-width scalar type of 1, 2, 4, 8, or 16 bytes, not {ty}"
                )));
            };
            let transforms = if stage_a.is_empty() {
                Vec::new()
            } else {
                validate_transforms(ty, base, stage_a)?
            };
            Ok(leaves
                .into_iter()
                .map(|leaf| match leaf {
                    StreamLeaf::NullMap => null_stream_plan(outer_method, outer_level),
                    _ => StreamCodecPlan {
                        auto_numeric: None,
                        auto_string: false,
                        transforms: transforms.clone(),
                        structural: StructuralCodec::Rle { elem_width },
                        outer: outer_method,
                        level: outer_level,
                        whole_string_blocks: false,
                    },
                })
                .collect())
        }
        [ParsedStage::BitPack] => {
            let Some((elem_width, signed)) = bitpack_type_info(base) else {
                return Err(invalid(format!(
                    "BITPACK codec requires an integer-backed fixed-width type of 1, 2, 4, or 8 bytes, not {ty}"
                )));
            };
            let mode = match stage_a {
                [] => BitPackMode::FoR,
                [ParsedStage::Transform(TransformKind::Delta)] => BitPackMode::Delta,
                _ => {
                    return Err(invalid(
                        "BITPACK supports only optional leading DELTA transform",
                    ));
                }
            };
            Ok(leaves
                .into_iter()
                .map(|leaf| match leaf {
                    StreamLeaf::NullMap => null_stream_plan(outer_method, outer_level),
                    _ => StreamCodecPlan {
                        auto_numeric: None,
                        auto_string: false,
                        transforms: Vec::new(),
                        structural: StructuralCodec::BitPacked {
                            elem_width,
                            signed,
                            mode,
                        },
                        outer: outer_method,
                        level: outer_level,
                        whole_string_blocks: false,
                    },
                })
                .collect())
        }
        [ParsedStage::Alp] => {
            if !stage_a.is_empty() {
                return Err(invalid("ALP codec cannot be combined with transforms"));
            }
            let elem_width = match base {
                DataType::Float32 => 4,
                DataType::Float64 => 8,
                _ => {
                    return Err(invalid(format!(
                        "ALP codec requires Float32 or Float64, not {ty}"
                    )));
                }
            };
            Ok(leaves
                .into_iter()
                .map(|leaf| match leaf {
                    StreamLeaf::NullMap => null_stream_plan(outer_method, outer_level),
                    _ => StreamCodecPlan {
                        auto_numeric: None,
                        auto_string: false,
                        transforms: Vec::new(),
                        structural: StructuralCodec::Alp { elem_width },
                        outer: outer_method,
                        level: outer_level,
                        whole_string_blocks: false,
                    },
                })
                .collect())
        }
        _ => Err(invalid(
            "invalid structural codec combination (at most one structural codec, or DICT, FSST)",
        )),
    }
}

fn validate_transforms(
    full_ty: &DataType,
    base: &DataType,
    stage_a: &[ParsedStage],
) -> Result<Vec<Transform>> {
    let mut transforms = Vec::with_capacity(stage_a.len());
    for stage in stage_a {
        let ParsedStage::Transform(kind) = *stage else {
            unreachable!();
        };
        let width = match kind {
            TransformKind::Gorilla => match base {
                DataType::Float32 => 4,
                DataType::Float64 => 8,
                _ => {
                    return Err(invalid(format!(
                        "GORILLA codec requires Float32 or Float64, not {full_ty}"
                    )));
                }
            },
            TransformKind::Delta | TransformKind::DoubleDelta | TransformKind::T64 => {
                integer_transform_width(base).ok_or_else(|| {
                    invalid(format!(
                        "{kind:?} codec requires a fixed-width non-floating-point type, not {full_ty}"
                    ))
                })?
            }
        };
        transforms.push(Transform::new(kind, width as u8)?);
    }
    Ok(transforms)
}

fn null_stream_plan(outer: Method, level: i32) -> StreamCodecPlan {
    if outer == Method::None {
        StreamCodecPlan::plain(Method::None, 0)
    } else {
        StreamCodecPlan {
            auto_numeric: Some(NumericStream::NullMap),
            auto_string: false,
            transforms: Vec::new(),
            structural: StructuralCodec::None,
            outer: if outer == Method::ZstdDict {
                Method::Zstd
            } else {
                outer
            },
            level,
            whole_string_blocks: false,
        }
    }
}

/**
 * Validate every column `CODEC(...)` clause on `table` eagerly during DDL validation.
 *
 * # Errors
 *
 * Returns the first invalid or unsupported column codec definition error.
 */
pub(crate) fn validate_table_codecs(table: &TableDef) -> Result<()> {
    for column in &table.columns {
        if !column.codec.is_empty() {
            validate_and_resolve_column_codec(&column.data_type, &column.codec)?;
        }
    }
    Ok(())
}
