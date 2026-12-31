/*!
 * Row-addressable on-disk segment storage over [`FileStore`].
 *
 * Raw payload columns and exact vectors live strictly on disk in flat row-addressable files
 * (`col_<idx>.bin` for fixed-width scalars and fixed-dimension vector slabs;
 * `col_<idx>.off` + `col_<idx>.dat` for variable-width types) so opening a table on cold
 * start keeps heap RSS near zero while reading any row `doc_id` takes O(1) positioned `read_at`.
 */

use std::sync::Arc;

use coordinator_columns::ColumnBuffer;
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_fileformat::type_codec::{read_type, write_type};
use coordinator_fileformat::value_codec::{fixed_size, read_value, write_value};
use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{
    DataType, Error, ErrorCode, Result, Row, Value, bf16_from_f64, bf16_to_f32, f16_from_f64,
    f16_to_f64,
};

const META_MAGIC_V1: &[u8; 4] = b"VSM\x01";
const META_MAGIC: &[u8; 4] = b"VSM\x02";

/** How one column is laid out on disk inside a segment directory. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnStorageKind {
    /** Fixed-width scalar/tuple stored contiguously at `row * width` in `col_<i>.bin`. */
    Fixed { width: u32 },
    /**
     * Fixed-dimension floating-point vector stored contiguously as raw little-endian scalars
     * at `row * dims * scalar_width` in `col_<i>.bin` for zero-parse rescore reads.
     */
    FixedVector { scalar: VectorScalar, dims: u32 },
    /** Plain `String` stored as raw UTF-8 bytes in `col_<i>.dat` with `u64` offsets in `col_<i>.off`. */
    PlainString,
    /** Arbitrary variable-width `DataType` encoded with `value_codec` + `u64` offsets in `col_<i>.off`. */
    VarCodec,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorScalar {
    F32,
    F64,
    F16,
    BF16,
}

impl VectorScalar {
    pub fn from_data_type(ty: &DataType) -> Option<Self> {
        let DataType::Array(elem) = ty else {
            return None;
        };
        match elem.as_ref() {
            DataType::Float32 => Some(Self::F32),
            DataType::Float64 => Some(Self::F64),
            DataType::Float16 => Some(Self::F16),
            DataType::BFloat16 => Some(Self::BF16),
            _ => None,
        }
    }

    pub fn elem_type(self) -> DataType {
        match self {
            Self::F32 => DataType::Float32,
            Self::F64 => DataType::Float64,
            Self::F16 => DataType::Float16,
            Self::BF16 => DataType::BFloat16,
        }
    }

    pub fn width(self) -> usize {
        match self {
            Self::F32 => 4,
            Self::F64 => 8,
            Self::F16 | Self::BF16 => 2,
        }
    }

    fn tag(self) -> u8 {
        match self {
            Self::F32 => 1,
            Self::F64 => 2,
            Self::F16 => 3,
            Self::BF16 => 4,
        }
    }

    fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::F32),
            2 => Ok(Self::F64),
            3 => Ok(Self::F16),
            4 => Ok(Self::BF16),
            _ => Err(Error::format("invalid VectorStore vector scalar tag")),
        }
    }

    #[inline]
    pub fn read_f64(self, bytes: &[u8], dim: usize) -> f64 {
        let off = dim * self.width();
        match self {
            Self::F32 => {
                f32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
                    as f64
            }
            Self::F64 => f64::from_le_bytes([
                bytes[off],
                bytes[off + 1],
                bytes[off + 2],
                bytes[off + 3],
                bytes[off + 4],
                bytes[off + 5],
                bytes[off + 6],
                bytes[off + 7],
            ]),
            Self::F16 => f16_to_f64(u16::from_le_bytes([bytes[off], bytes[off + 1]])),
            Self::BF16 => bf16_to_f32(u16::from_le_bytes([bytes[off], bytes[off + 1]])) as f64,
        }
    }

    #[inline]
    pub fn read_f32(self, bytes: &[u8], dim: usize) -> f32 {
        let off = dim * self.width();
        match self {
            Self::F32 => {
                f32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
            }
            Self::F64 => f64::from_le_bytes([
                bytes[off],
                bytes[off + 1],
                bytes[off + 2],
                bytes[off + 3],
                bytes[off + 4],
                bytes[off + 5],
                bytes[off + 6],
                bytes[off + 7],
            ]) as f32,
            Self::F16 => f16_to_f64(u16::from_le_bytes([bytes[off], bytes[off + 1]])) as f32,
            Self::BF16 => bf16_to_f32(u16::from_le_bytes([bytes[off], bytes[off + 1]])),
        }
    }

    pub fn write_value_slice(self, dims: usize, value: &Value, out: &mut Vec<u8>) -> Result<()> {
        let Value::Array(items) = value else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "VectorStore vector column requires Array values",
            ));
        };
        if items.len() != dims {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "vector dimension mismatch: expected {dims}, got {}",
                    items.len()
                ),
            ));
        }
        for item in items.iter() {
            let f = value_as_f64(item)?;
            match self {
                Self::F32 => out.extend_from_slice(&(f as f32).to_le_bytes()),
                Self::F64 => out.extend_from_slice(&f.to_le_bytes()),
                Self::F16 => out.extend_from_slice(&f16_from_f64(f).to_le_bytes()),
                Self::BF16 => out.extend_from_slice(&bf16_from_f64(f).to_le_bytes()),
            }
        }
        Ok(())
    }

    pub fn decode_array(self, dims: usize, bytes: &[u8]) -> Value {
        let mut items = Vec::with_capacity(dims);
        for d in 0..dims {
            let v = match self {
                Self::F32 => Value::Float64(self.read_f32(bytes, d) as f64),
                Self::F64 => Value::Float64(self.read_f64(bytes, d)),
                Self::F16 => Value::Float64(self.read_f64(bytes, d)),
                Self::BF16 => Value::Float64(self.read_f32(bytes, d) as f64),
            };
            items.push(v);
        }
        Value::Array(items.into())
    }
}

pub fn value_as_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Float64(v) => Ok(*v),
        Value::Int64(v) => Ok(*v as f64),
        Value::UInt64(v) => Ok(*v as f64),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector element must be numeric",
        )),
    }
}

/** One persisted column's schema and physical layout inside a segment. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentColumnMeta {
    pub name: String,
    pub data_type: DataType,
    pub kind: ColumnStorageKind,
    pub bytes_on_disk: u64,
}

/** Persisted metadata header for one immutable segment (`meta.bin`). */
#[derive(Debug, Clone)]
pub struct SegmentMeta {
    pub id: u64,
    pub level: u32,
    pub row_count: u32,
    pub columns: Vec<SegmentColumnMeta>,
    pub vector_index_ids: Vec<u128>,
    pub text_index_ids: Vec<u128>,
    pub payload_index_cols: Vec<usize>,
    pub total_bytes: u64,
    /** Catalog `metadata_revision` active when this segment was built. */
    pub schema_rev: u128,
}

impl SegmentMeta {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::with_capacity(256);
        buf.extend_from_slice(META_MAGIC);
        buf.extend_from_slice(&self.id.to_le_bytes());
        buf.extend_from_slice(&self.level.to_le_bytes());
        buf.extend_from_slice(&self.row_count.to_le_bytes());
        buf.extend_from_slice(&self.total_bytes.to_le_bytes());
        write_var_uint(self.columns.len() as u64, &mut buf);
        for col in &self.columns {
            write_var_uint(col.name.len() as u64, &mut buf);
            buf.extend_from_slice(col.name.as_bytes());
            write_type(&col.data_type, &mut buf);
            match &col.kind {
                ColumnStorageKind::Fixed { width } => {
                    buf.push(1);
                    buf.extend_from_slice(&width.to_le_bytes());
                }
                ColumnStorageKind::FixedVector { scalar, dims } => {
                    buf.push(2);
                    buf.push(scalar.tag());
                    buf.extend_from_slice(&dims.to_le_bytes());
                }
                ColumnStorageKind::PlainString => {
                    buf.push(3);
                }
                ColumnStorageKind::VarCodec => {
                    buf.push(4);
                }
            }
            buf.extend_from_slice(&col.bytes_on_disk.to_le_bytes());
        }
        write_var_uint(self.vector_index_ids.len() as u64, &mut buf);
        for id in &self.vector_index_ids {
            buf.extend_from_slice(&id.to_le_bytes());
        }
        write_var_uint(self.text_index_ids.len() as u64, &mut buf);
        for id in &self.text_index_ids {
            buf.extend_from_slice(&id.to_le_bytes());
        }
        write_var_uint(self.payload_index_cols.len() as u64, &mut buf);
        for &c in &self.payload_index_cols {
            write_var_uint(c as u64, &mut buf);
        }
        buf.extend_from_slice(&self.schema_rev.to_le_bytes());
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 8 {
            return Err(Error::format("invalid VectorStore segment meta magic"));
        }
        let magic = &bytes[..4];
        let has_schema_rev = if magic == META_MAGIC {
            true
        } else if magic == META_MAGIC_V1 {
            false
        } else {
            return Err(Error::format("invalid VectorStore segment meta magic"));
        };
        let payload = &bytes[..bytes.len() - 4];
        let want_crc_bytes: [u8; 4] = bytes[bytes.len() - 4..]
            .try_into()
            .map_err(|_| Error::format("truncated VectorStore segment meta trailer"))?;
        let want_crc = u32::from_le_bytes(want_crc_bytes);
        if crc32c::crc32c(payload) != want_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                "VectorStore segment meta checksum mismatch",
            ));
        }
        let mut pos = 4usize;
        let id = read_u64(payload, &mut pos)?;
        let level = read_u32(payload, &mut pos)?;
        let row_count = read_u32(payload, &mut pos)?;
        let total_bytes = read_u64(payload, &mut pos)?;
        let col_count = read_var_u64(payload, &mut pos)? as usize;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let name_len = read_var_u64(payload, &mut pos)? as usize;
            let name_bytes = read_slice(payload, &mut pos, name_len)?;
            let name = String::from_utf8(name_bytes.to_vec())
                .map_err(|_| Error::format("invalid UTF-8 column name in segment meta"))?;
            let mut rest = &payload[pos..];
            let data_type = read_type(&mut rest)?;
            pos = payload.len() - rest.len();
            let tag = read_u8(payload, &mut pos)?;
            let kind = match tag {
                1 => ColumnStorageKind::Fixed {
                    width: read_u32(payload, &mut pos)?,
                },
                2 => ColumnStorageKind::FixedVector {
                    scalar: VectorScalar::from_tag(read_u8(payload, &mut pos)?)?,
                    dims: read_u32(payload, &mut pos)?,
                },
                3 => ColumnStorageKind::PlainString,
                4 => ColumnStorageKind::VarCodec,
                _ => return Err(Error::format("invalid column storage kind tag")),
            };
            let bytes_on_disk = read_u64(payload, &mut pos)?;
            columns.push(SegmentColumnMeta {
                name,
                data_type,
                kind,
                bytes_on_disk,
            });
        }
        let vcount = read_var_u64(payload, &mut pos)? as usize;
        let mut vector_index_ids = Vec::with_capacity(vcount);
        for _ in 0..vcount {
            vector_index_ids.push(read_u128(payload, &mut pos)?);
        }
        let tcount = read_var_u64(payload, &mut pos)? as usize;
        let mut text_index_ids = Vec::with_capacity(tcount);
        for _ in 0..tcount {
            text_index_ids.push(read_u128(payload, &mut pos)?);
        }
        let pcount = read_var_u64(payload, &mut pos)? as usize;
        let mut payload_index_cols = Vec::with_capacity(pcount);
        for _ in 0..pcount {
            payload_index_cols.push(read_var_u64(payload, &mut pos)? as usize);
        }
        let schema_rev = if has_schema_rev {
            read_u128(payload, &mut pos)?
        } else {
            0
        };
        Ok(Self {
            id,
            level,
            row_count,
            columns,
            vector_index_ids,
            text_index_ids,
            payload_index_cols,
            total_bytes,
            schema_rev,
        })
    }
}

/** Choose the optimal on-disk layout for column `ty`. */
pub fn choose_column_kind(ty: &DataType, vector_dims: Option<u32>) -> ColumnStorageKind {
    if let Some(dims) = vector_dims
        && let Some(scalar) = VectorScalar::from_data_type(ty)
    {
        return ColumnStorageKind::FixedVector { scalar, dims };
    }
    if matches!(ty, DataType::String) {
        return ColumnStorageKind::PlainString;
    }
    if let Some(w) = fixed_size(ty)
        && w > 0
        && w <= u32::MAX as usize
    {
        return ColumnStorageKind::Fixed { width: w as u32 };
    }
    ColumnStorageKind::VarCodec
}

/** Write all rows of one column into `seg_dir` inside `files`, returning bytes written. */
pub fn write_column_files(
    files: &dyn FileStore,
    seg_dir: &str,
    col_idx: usize,
    ty: &DataType,
    kind: &ColumnStorageKind,
    rows: &[Row],
    sync: bool,
) -> Result<u64> {
    match kind {
        ColumnStorageKind::Fixed { width } => {
            let w = *width as usize;
            let mut buf = Vec::with_capacity(rows.len().saturating_mul(w));
            for row in rows {
                let before = buf.len();
                write_value(ty, &row[col_idx], &mut buf)?;
                if buf.len() - before != w {
                    return Err(Error::format(format!(
                        "fixed column {col_idx} wrote {} bytes, expected {w}",
                        buf.len() - before
                    )));
                }
            }
            let path = format!("{seg_dir}/col_{col_idx}.bin");
            write_all_file(files, &path, &buf, sync)?;
            Ok(buf.len() as u64)
        }
        ColumnStorageKind::FixedVector { scalar, dims } => {
            let d = *dims as usize;
            let mut buf = Vec::with_capacity(rows.len().saturating_mul(d * scalar.width()));
            for row in rows {
                scalar.write_value_slice(d, &row[col_idx], &mut buf)?;
            }
            let path = format!("{seg_dir}/col_{col_idx}.bin");
            write_all_file(files, &path, &buf, sync)?;
            Ok(buf.len() as u64)
        }
        ColumnStorageKind::PlainString => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 8);
            let mut data = Vec::new();
            let mut cur: u64 = 0;
            offsets.extend_from_slice(&cur.to_le_bytes());
            for row in rows {
                let Value::String(bytes) = &row[col_idx] else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "expected String value for PlainString column",
                    ));
                };
                data.extend_from_slice(bytes);
                cur = data.len() as u64;
                offsets.extend_from_slice(&cur.to_le_bytes());
            }
            let off_path = format!("{seg_dir}/col_{col_idx}.off");
            let dat_path = format!("{seg_dir}/col_{col_idx}.dat");
            write_all_file(files, &off_path, &offsets, sync)?;
            write_all_file(files, &dat_path, &data, sync)?;
            Ok((offsets.len() + data.len()) as u64)
        }
        ColumnStorageKind::VarCodec => {
            let mut offsets = Vec::with_capacity((rows.len() + 1) * 8);
            let mut data = Vec::new();
            let mut cur: u64 = 0;
            offsets.extend_from_slice(&cur.to_le_bytes());
            for row in rows {
                write_value(ty, &row[col_idx], &mut data)?;
                cur = data.len() as u64;
                offsets.extend_from_slice(&cur.to_le_bytes());
            }
            let off_path = format!("{seg_dir}/col_{col_idx}.off");
            let dat_path = format!("{seg_dir}/col_{col_idx}.dat");
            write_all_file(files, &off_path, &offsets, sync)?;
            write_all_file(files, &dat_path, &data, sync)?;
            Ok((offsets.len() + data.len()) as u64)
        }
    }
}

/** Write a complete file atomically or directly (inside a staged segment directory). */
pub fn write_all_file(files: &dyn FileStore, path: &str, bytes: &[u8], sync: bool) -> Result<()> {
    let f = files.create(path)?;
    if !bytes.is_empty() {
        f.write_all_at(bytes, 0)?;
    }
    if sync {
        f.sync()?;
    }
    Ok(())
}

/** Read an entire file from `files`. */
pub fn read_all_file(files: &dyn FileStore, path: &str) -> Result<Vec<u8>> {
    let f = files.open_read(path)?;
    let len = f.len()? as usize;
    let mut buf = vec![0u8; len];
    if len > 0 {
        f.read_exact_at(&mut buf, 0)?;
    }
    Ok(buf)
}

/** Open handles to one column's disk files for O(1) random `read_row(doc_id)`. */
pub enum OpenColumnFile {
    Fixed {
        file: Arc<dyn StoreFile>,
        width: usize,
        ty: DataType,
    },
    FixedVector {
        file: Arc<dyn StoreFile>,
        scalar: VectorScalar,
        dims: usize,
    },
    PlainString {
        off: Arc<dyn StoreFile>,
        dat: Arc<dyn StoreFile>,
    },
    VarCodec {
        off: Arc<dyn StoreFile>,
        dat: Arc<dyn StoreFile>,
        ty: DataType,
    },
}

impl OpenColumnFile {
    pub fn open(
        files: &dyn FileStore,
        seg_dir: &str,
        col_idx: usize,
        meta: &SegmentColumnMeta,
    ) -> Result<Self> {
        match &meta.kind {
            ColumnStorageKind::Fixed { width } => Ok(Self::Fixed {
                file: files.open_read(&format!("{seg_dir}/col_{col_idx}.bin"))?,
                width: *width as usize,
                ty: meta.data_type.clone(),
            }),
            ColumnStorageKind::FixedVector { scalar, dims } => Ok(Self::FixedVector {
                file: files.open_read(&format!("{seg_dir}/col_{col_idx}.bin"))?,
                scalar: *scalar,
                dims: *dims as usize,
            }),
            ColumnStorageKind::PlainString => Ok(Self::PlainString {
                off: files.open_read(&format!("{seg_dir}/col_{col_idx}.off"))?,
                dat: files.open_read(&format!("{seg_dir}/col_{col_idx}.dat"))?,
            }),
            ColumnStorageKind::VarCodec => Ok(Self::VarCodec {
                off: files.open_read(&format!("{seg_dir}/col_{col_idx}.off"))?,
                dat: files.open_read(&format!("{seg_dir}/col_{col_idx}.dat"))?,
                ty: meta.data_type.clone(),
            }),
        }
    }

    /** Read one row's value at `doc_id` with O(1) positioned `read_at`. */
    pub fn read_value_at(&self, doc_id: u32, scratch: &mut Vec<u8>) -> Result<Value> {
        match self {
            Self::Fixed { file, width, ty } => {
                scratch.resize(*width, 0);
                file.read_exact_at(scratch, u64::from(doc_id) * (*width as u64))?;
                let mut rest = scratch.as_slice();
                read_value(ty, &mut rest)
            }
            Self::FixedVector { file, scalar, dims } => {
                let stride = *dims * scalar.width();
                scratch.resize(stride, 0);
                file.read_exact_at(scratch, u64::from(doc_id) * (stride as u64))?;
                Ok(scalar.decode_array(*dims, scratch))
            }
            Self::PlainString { off, dat } => {
                let mut pair = [0u8; 16];
                off.read_exact_at(&mut pair, u64::from(doc_id) * 8)?;
                let start = le_u64_at(&pair, 0);
                let end = le_u64_at(&pair, 8);
                let len = (end - start) as usize;
                let mut out = vec![0u8; len];
                if len > 0 {
                    dat.read_exact_at(&mut out, start)?;
                }
                Ok(Value::String(out.into()))
            }
            Self::VarCodec { off, dat, ty } => {
                let mut pair = [0u8; 16];
                off.read_exact_at(&mut pair, u64::from(doc_id) * 8)?;
                let start = le_u64_at(&pair, 0);
                let end = le_u64_at(&pair, 8);
                let len = (end - start) as usize;
                scratch.resize(len, 0);
                if len > 0 {
                    dat.read_exact_at(scratch, start)?;
                }
                let mut rest = scratch.as_slice();
                read_value(ty, &mut rest)
            }
        }
    }

    /** Zero-allocation exact byte equality check for a `String` or `UUID` row (for `SortedHashBytes`). */
    pub fn string_equals_at(
        &self,
        doc_id: u32,
        target: &[u8],
        scratch: &mut Vec<u8>,
    ) -> Result<bool> {
        match self {
            Self::PlainString { off, dat } => {
                let mut pair = [0u8; 16];
                off.read_exact_at(&mut pair, u64::from(doc_id) * 8)?;
                let start = le_u64_at(&pair, 0);
                let end = le_u64_at(&pair, 8);
                let len = (end - start) as usize;
                if len != target.len() {
                    return Ok(false);
                }
                if len == 0 {
                    return Ok(true);
                }
                scratch.resize(len, 0);
                dat.read_exact_at(scratch, start)?;
                Ok(scratch.as_slice() == target)
            }
            Self::Fixed {
                file,
                width: 16,
                ty,
            } if target.len() == 16
                && matches!(
                    ty.remove_nullable().remove_low_cardinality(),
                    DataType::Uuid
                ) =>
            {
                let mut disk = [0u8; 16];
                file.read_exact_at(&mut disk, u64::from(doc_id) * 16)?;
                let high = le_u64_at(&disk, 0);
                let low = le_u64_at(&disk, 8);
                let be = coordinator_types::u128_from_limbs([low, high]).to_be_bytes();
                Ok(be.as_slice() == target)
            }
            Self::VarCodec { .. } => {
                let v = self.read_value_at(doc_id, scratch)?;
                match v {
                    Value::String(b) => Ok(b.as_ref() == target),
                    Value::UInt128(limbs) if target.len() == 16 => {
                        Ok(coordinator_types::u128_from_limbs(limbs)
                            .to_be_bytes()
                            .as_slice()
                            == target)
                    }
                    _ => Ok(false),
                }
            }
            _ => Ok(false),
        }
    }

    /**
     * Read a sorted ascending batch of `docs` using bounded bulk `read_exact_at` I/O
     * (1–2 syscalls per column instead of `O(docs.len())` syscalls), invoking `push` for each value.
     */
    pub fn read_values_batch(
        &self,
        docs: &[u32],
        mut push: impl FnMut(Value) -> Result<()>,
    ) -> Result<()> {
        if docs.is_empty() {
            return Ok(());
        }
        const MAX_BULK_BYTES: usize = 4 << 20;
        const MAX_OFF_BYTES: usize = 2 << 20;
        let min_doc = docs[0];
        let max_doc = docs[docs.len() - 1];
        let span_rows = (max_doc.saturating_sub(min_doc) as usize).saturating_add(1);

        match self {
            Self::Fixed { file, width, ty } => {
                let span_bytes = span_rows.saturating_mul(*width);
                let max_span = docs
                    .len()
                    .saturating_mul(*width)
                    .saturating_mul(32)
                    .clamp(131_072, MAX_BULK_BYTES);
                if docs.len() >= 16 && span_bytes <= max_span {
                    let mut buf = vec![0u8; span_bytes];
                    file.read_exact_at(&mut buf, u64::from(min_doc) * (*width as u64))?;
                    for &d in docs {
                        let start = (d - min_doc) as usize * *width;
                        let mut rest = &buf[start..start + *width];
                        push(read_value(ty, &mut rest)?)?;
                    }
                    return Ok(());
                }
            }
            Self::FixedVector { file, scalar, dims } => {
                let stride = *dims * scalar.width();
                let span_bytes = span_rows.saturating_mul(stride);
                let max_span = docs
                    .len()
                    .saturating_mul(stride)
                    .saturating_mul(8)
                    .clamp(131_072, MAX_BULK_BYTES);
                if docs.len() >= 16 && span_bytes <= max_span {
                    let mut buf = vec![0u8; span_bytes];
                    file.read_exact_at(&mut buf, u64::from(min_doc) * (stride as u64))?;
                    for &d in docs {
                        let start = (d - min_doc) as usize * stride;
                        push(scalar.decode_array(*dims, &buf[start..start + stride]))?;
                    }
                    return Ok(());
                }
            }
            Self::PlainString { off, dat } => {
                let off_bytes = span_rows.saturating_add(1).saturating_mul(8);
                let max_off = docs
                    .len()
                    .saturating_mul(8)
                    .saturating_mul(32)
                    .clamp(131_072, MAX_OFF_BYTES);
                if docs.len() >= 16 && off_bytes <= max_off {
                    let mut off_buf = vec![0u8; off_bytes];
                    off.read_exact_at(&mut off_buf, u64::from(min_doc) * 8)?;
                    let first_off = le_u64_at(&off_buf, 0);
                    let last_off = le_u64_at(&off_buf, off_bytes - 8);
                    let dat_span = last_off.saturating_sub(first_off) as usize;
                    if dat_span <= MAX_BULK_BYTES {
                        let mut dat_buf = vec![0u8; dat_span];
                        if dat_span > 0 {
                            dat.read_exact_at(&mut dat_buf, first_off)?;
                        }
                        for &d in docs {
                            let idx = (d - min_doc) as usize * 8;
                            let s = le_u64_at(&off_buf, idx);
                            let e = le_u64_at(&off_buf, idx + 8);
                            let rel_s = (s - first_off) as usize;
                            let rel_e = (e - first_off) as usize;
                            push(Value::String(dat_buf[rel_s..rel_e].into()))?;
                        }
                        return Ok(());
                    }
                    for &d in docs {
                        let idx = (d - min_doc) as usize * 8;
                        let s = le_u64_at(&off_buf, idx);
                        let e = le_u64_at(&off_buf, idx + 8);
                        let len = (e - s) as usize;
                        let mut out = vec![0u8; len];
                        if len > 0 {
                            dat.read_exact_at(&mut out, s)?;
                        }
                        push(Value::String(out.into()))?;
                    }
                    return Ok(());
                }
            }
            Self::VarCodec { off, dat, ty } => {
                let off_bytes = span_rows.saturating_add(1).saturating_mul(8);
                if docs.len() >= 16 && off_bytes <= MAX_OFF_BYTES {
                    let mut off_buf = vec![0u8; off_bytes];
                    off.read_exact_at(&mut off_buf, u64::from(min_doc) * 8)?;
                    let first_off = le_u64_at(&off_buf, 0);
                    let last_off = le_u64_at(&off_buf, off_bytes - 8);
                    let dat_span = last_off.saturating_sub(first_off) as usize;
                    if dat_span <= MAX_BULK_BYTES {
                        let mut dat_buf = vec![0u8; dat_span];
                        if dat_span > 0 {
                            dat.read_exact_at(&mut dat_buf, first_off)?;
                        }
                        for &d in docs {
                            let idx = (d - min_doc) as usize * 8;
                            let s = le_u64_at(&off_buf, idx);
                            let e = le_u64_at(&off_buf, idx + 8);
                            let mut rest =
                                &dat_buf[(s - first_off) as usize..(e - first_off) as usize];
                            push(read_value(ty, &mut rest)?)?;
                        }
                        return Ok(());
                    }
                    let mut scratch = Vec::new();
                    for &d in docs {
                        let idx = (d - min_doc) as usize * 8;
                        let s = le_u64_at(&off_buf, idx);
                        let e = le_u64_at(&off_buf, idx + 8);
                        let len = (e - s) as usize;
                        scratch.resize(len, 0);
                        if len > 0 {
                            dat.read_exact_at(&mut scratch, s)?;
                        }
                        let mut rest = scratch.as_slice();
                        push(read_value(ty, &mut rest)?)?;
                    }
                    return Ok(());
                }
            }
        }

        let mut scratch = Vec::new();
        for &d in docs {
            push(self.read_value_at(d, &mut scratch)?)?;
        }
        Ok(())
    }

    /**
     * Read a sorted ascending batch of `docs` directly into a typed [`ColumnBuffer`] without
     * per-row `Value` boxing or `Arc<[u8]>` heap allocations on `PlainString` / `Fixed` columns.
     */
    pub fn read_into_buffer(&self, docs: &[u32], out: &mut ColumnBuffer) -> Result<()> {
        if docs.is_empty() {
            return Ok(());
        }
        const MAX_BULK_BYTES: usize = 4 << 20;
        const MAX_OFF_BYTES: usize = 2 << 20;
        let min_doc = docs[0];
        let max_doc = docs[docs.len() - 1];
        let span_rows = (max_doc.saturating_sub(min_doc) as usize).saturating_add(1);

        match self {
            Self::PlainString { off, dat } => {
                let off_bytes = span_rows.saturating_add(1).saturating_mul(8);
                let max_off = docs
                    .len()
                    .saturating_mul(8)
                    .saturating_mul(32)
                    .clamp(131_072, MAX_OFF_BYTES);
                if docs.len() >= 16 && off_bytes <= max_off {
                    let mut off_buf = vec![0u8; off_bytes];
                    off.read_exact_at(&mut off_buf, u64::from(min_doc) * 8)?;
                    let first_off = le_u64_at(&off_buf, 0);
                    let last_off = le_u64_at(&off_buf, off_bytes - 8);
                    let dat_span = last_off.saturating_sub(first_off) as usize;
                    if dat_span <= MAX_BULK_BYTES {
                        let mut dat_buf = vec![0u8; dat_span];
                        if dat_span > 0 {
                            dat.read_exact_at(&mut dat_buf, first_off)?;
                        }
                        for &d in docs {
                            let idx = (d - min_doc) as usize * 8;
                            let s = le_u64_at(&off_buf, idx);
                            let e = le_u64_at(&off_buf, idx + 8);
                            let rel_s = (s - first_off) as usize;
                            let rel_e = (e - first_off) as usize;
                            out.push_bytes(&dat_buf[rel_s..rel_e])?;
                        }
                        return Ok(());
                    }
                    let mut scratch = Vec::new();
                    for &d in docs {
                        let idx = (d - min_doc) as usize * 8;
                        let s = le_u64_at(&off_buf, idx);
                        let e = le_u64_at(&off_buf, idx + 8);
                        let len = (e - s) as usize;
                        scratch.resize(len, 0);
                        if len > 0 {
                            dat.read_exact_at(&mut scratch, s)?;
                        }
                        out.push_bytes(&scratch)?;
                    }
                    return Ok(());
                }
            }
            Self::Fixed { file, width, ty } => {
                let span_bytes = span_rows.saturating_mul(*width);
                let max_span = docs
                    .len()
                    .saturating_mul(*width)
                    .saturating_mul(32)
                    .clamp(131_072, MAX_BULK_BYTES);
                if docs.len() >= 16 && span_bytes <= max_span {
                    let mut buf = vec![0u8; span_bytes];
                    file.read_exact_at(&mut buf, u64::from(min_doc) * (*width as u64))?;
                    match ty {
                        DataType::UInt8 => {
                            for &d in docs {
                                out.push_u64(u64::from(buf[(d - min_doc) as usize]))?;
                            }
                            return Ok(());
                        }
                        DataType::UInt16 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 2;
                                out.push_u64(u64::from(u16::from_le_bytes([buf[p], buf[p + 1]])))?;
                            }
                            return Ok(());
                        }
                        DataType::UInt32 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 4;
                                out.push_u64(u64::from(u32::from_le_bytes([
                                    buf[p],
                                    buf[p + 1],
                                    buf[p + 2],
                                    buf[p + 3],
                                ])))?;
                            }
                            return Ok(());
                        }
                        DataType::UInt64 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 8;
                                out.push_u64(le_u64_at(&buf, p))?;
                            }
                            return Ok(());
                        }
                        DataType::Int32 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 4;
                                out.push_i64(i64::from(i32::from_le_bytes([
                                    buf[p],
                                    buf[p + 1],
                                    buf[p + 2],
                                    buf[p + 3],
                                ])))?;
                            }
                            return Ok(());
                        }
                        DataType::Int64 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 8;
                                out.push_i64(le_u64_at(&buf, p) as i64)?;
                            }
                            return Ok(());
                        }
                        DataType::Float32 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 4;
                                out.push_f64(f64::from(f32::from_le_bytes([
                                    buf[p],
                                    buf[p + 1],
                                    buf[p + 2],
                                    buf[p + 3],
                                ])))?;
                            }
                            return Ok(());
                        }
                        DataType::Float64 => {
                            for &d in docs {
                                let p = (d - min_doc) as usize * 8;
                                out.push_f64(f64::from_bits(le_u64_at(&buf, p)))?;
                            }
                            return Ok(());
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        self.read_values_batch(docs, |val| out.push(val))
    }

    /** Read raw vector bytes for `doc_id` into `out` (fast exact rescore path). */
    pub fn read_raw_vector_at(
        &self,
        doc_id: u32,
        out: &mut Vec<u8>,
    ) -> Result<(VectorScalar, usize)> {
        let Self::FixedVector { file, scalar, dims } = self else {
            return Err(Error::format("column is not stored as FixedVector"));
        };
        let stride = *dims * scalar.width();
        out.resize(stride, 0);
        file.read_exact_at(out, u64::from(doc_id) * (stride as u64))?;
        Ok((*scalar, *dims))
    }

    /** Read a contiguous range `[start_row .. start_row + count)` of raw bytes for fixed columns. */
    #[allow(dead_code)]
    pub fn read_fixed_chunk(
        &self,
        start_row: u32,
        count: usize,
        buf: &mut Vec<u8>,
    ) -> Result<usize> {
        let Self::Fixed { file, width, .. } = self else {
            return Err(Error::format("column is not stored as Fixed"));
        };
        let bytes = count * *width;
        buf.resize(bytes, 0);
        if bytes > 0 {
            file.read_exact_at(buf, u64::from(start_row) * (*width as u64))?;
        }
        Ok(*width)
    }

    /** Direct access to underlying fixed-width vector file (for coalesced bulk rescore reads). */
    pub fn fixed_vector_file(&self) -> Option<(&Arc<dyn StoreFile>, VectorScalar, usize)> {
        match self {
            Self::FixedVector { file, scalar, dims } => Some((file, *scalar, *dims)),
            _ => None,
        }
    }

    /** Direct access to underlying fixed file (e.g. for binary search on sorted columns). */
    pub fn fixed_file(&self) -> Option<(&Arc<dyn StoreFile>, usize, &DataType)> {
        match self {
            Self::Fixed { file, width, ty } => Some((file, *width, ty)),
            _ => None,
        }
    }
}

fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8> {
    let b = *buf
        .get(*pos)
        .ok_or_else(|| Error::format("unexpected EOF in segment meta"))?;
    *pos += 1;
    Ok(b)
}

#[inline(always)]
fn le_u64_at(buf: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        buf[off],
        buf[off + 1],
        buf[off + 2],
        buf[off + 3],
        buf[off + 4],
        buf[off + 5],
        buf[off + 6],
        buf[off + 7],
    ])
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let raw: [u8; 4] = read_slice(buf, pos, 4)?
        .try_into()
        .map_err(|_| Error::format("unexpected EOF in segment meta"))?;
    Ok(u32::from_le_bytes(raw))
}

fn read_u64(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let raw: [u8; 8] = read_slice(buf, pos, 8)?
        .try_into()
        .map_err(|_| Error::format("unexpected EOF in segment meta"))?;
    Ok(u64::from_le_bytes(raw))
}

fn read_u128(buf: &[u8], pos: &mut usize) -> Result<u128> {
    let raw: [u8; 16] = read_slice(buf, pos, 16)?
        .try_into()
        .map_err(|_| Error::format("unexpected EOF in segment meta"))?;
    Ok(u128::from_le_bytes(raw))
}

fn read_var_u64(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut rest = &buf[*pos..];
    let v = read_var_uint(&mut rest)?;
    *pos = buf.len() - rest.len();
    Ok(v)
}

fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::format("overflow in segment meta"))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::format("unexpected EOF in segment meta"))?;
    *pos = end;
    Ok(s)
}
