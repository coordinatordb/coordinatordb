/*! Immutable HNSW blocks with row-addressable full-precision vectors. */

use std::sync::Arc;

use coordinator_types::{
    DataType, Error, ErrorCode, Result, Value, VectorIndexDef, VectorMetric, VectorQuantization,
    bf16_from_f64, bf16_to_f32, f16_from_f64, f16_to_f64, vector_distance, vector_metric_uses_f32,
};
use usearch::{Index, IndexOptions, MetricKind, ScalarKind};

const MAGIC: &[u8; 4] = b"CVI\x03";
const HEADER: usize = 44;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorScalar {
    F64,
    F32,
    BF16,
    F16,
}

impl VectorScalar {
    fn from_data_type(ty: &DataType) -> Result<Self> {
        let DataType::Array(element) = ty else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "vector_similarity requires an array column",
            ));
        };
        match element.as_ref() {
            DataType::Float64 => Ok(Self::F64),
            DataType::Float32 => Ok(Self::F32),
            DataType::BFloat16 => Ok(Self::BF16),
            DataType::Float16 => Ok(Self::F16),
            _ => Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "vector_similarity requires floating-point array elements",
            )),
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::F64 => DataType::Float64,
            Self::F32 => DataType::Float32,
            Self::BF16 => DataType::BFloat16,
            Self::F16 => DataType::Float16,
        }
    }

    fn tag(self) -> u8 {
        match self {
            Self::F64 => 1,
            Self::F32 => 2,
            Self::BF16 => 3,
            Self::F16 => 4,
        }
    }

    fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::F64),
            2 => Ok(Self::F32),
            3 => Ok(Self::BF16),
            4 => Ok(Self::F16),
            _ => Err(Error::format("invalid vector index scalar type")),
        }
    }

    fn size(self) -> usize {
        match self {
            Self::F64 => 8,
            Self::F32 => 4,
            Self::BF16 | Self::F16 => 2,
        }
    }

    fn read(self, bytes: &[u8], index: usize) -> f64 {
        let offset = index * self.size();
        match self {
            Self::F64 => f64::from_le_bytes(
                bytes[offset..offset + 8]
                    .try_into()
                    .expect("validated Float64 vector bytes"),
            ),
            Self::F32 => f32::from_le_bytes(
                bytes[offset..offset + 4]
                    .try_into()
                    .expect("validated Float32 vector bytes"),
            ) as f64,
            Self::BF16 => bf16_to_f32(u16::from_le_bytes(
                bytes[offset..offset + 2]
                    .try_into()
                    .expect("validated BFloat16 vector bytes"),
            )) as f64,
            Self::F16 => f16_to_f64(u16::from_le_bytes(
                bytes[offset..offset + 2]
                    .try_into()
                    .expect("validated Float16 vector bytes"),
            )),
        }
    }
}

pub(crate) struct VectorBuilder {
    def: VectorIndexDef,
    scalar: VectorScalar,
    index: Index,
    exact: Vec<u8>,
    row_ids: Vec<u64>,
    rows: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct VectorMatch {
    pub row: u64,
    pub distance: f64,
}

impl VectorBuilder {
    pub fn new(def: VectorIndexDef, data_type: &DataType) -> Result<Self> {
        let index = Index::new(&options(def)).map_err(ffi_error(ErrorCode::InvalidArgument))?;
        Ok(Self {
            def,
            scalar: VectorScalar::from_data_type(data_type)?,
            index,
            exact: Vec::new(),
            row_ids: Vec::new(),
            rows: 0,
        })
    }

    pub fn push(&mut self, row: u64, value: &Value) -> Result<()> {
        if self.row_ids.last().is_some_and(|&last| row <= last) {
            return Err(Error::internal(
                "duplicate or unordered row in vector index block",
            ));
        }
        let Value::Array(elements) = value else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "vector_similarity requires an array value",
            ));
        };
        if elements.len() != self.def.dimensions as usize {
            return Err(Error::new(
                ErrorCode::SizesOfArraysDontMatch,
                format!(
                    "vector index requires dimension {}, got {}",
                    self.def.dimensions,
                    elements.len()
                ),
            ));
        }
        let mut exact = Vec::with_capacity(elements.len() * self.scalar.size());
        for element in elements.iter() {
            let value = float64(element)?;
            match self.scalar {
                VectorScalar::F64 => exact.extend(value.to_le_bytes()),
                VectorScalar::F32 => exact.extend((value as f32).to_le_bytes()),
                VectorScalar::BF16 => exact.extend(bf16_from_f64(value).to_le_bytes()),
                VectorScalar::F16 => exact.extend(f16_from_f64(value).to_le_bytes()),
            }
        }
        let capacity = self.index.capacity();
        if self.rows as usize >= capacity {
            self.index
                .reserve(capacity.saturating_mul(2).max(1))
                .map_err(ffi_error(ErrorCode::InvalidArgument))?;
        }
        if self.def.quantization == VectorQuantization::F64 {
            let vector = elements.iter().map(float64).collect::<Result<Vec<_>>>()?;
            self.index
                .add(row, &vector)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?;
        } else {
            let vector = elements.iter().map(float32).collect::<Result<Vec<_>>>()?;
            self.index
                .add(row, &vector)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?;
        }
        self.rows = self
            .rows
            .checked_add(1)
            .ok_or_else(|| Error::internal("vector index row count overflow"))?;
        self.row_ids.push(row);
        self.exact.extend(exact);
        Ok(())
    }

    pub fn finish(self) -> Result<Vec<u8>> {
        if self.index.size() as u64 != self.rows {
            return Err(Error::internal(
                "vector index graph and exact row counts differ",
            ));
        }
        let mut graph = vec![0; self.index.serialized_length()];
        self.index
            .save_to_buffer(&mut graph)
            .map_err(ffi_error(ErrorCode::InternalError))?;
        let expected = exact_len(self.rows, self.def.dimensions, self.scalar)?;
        if self.exact.len() != expected {
            return Err(Error::internal(
                "vector index exact payload has the wrong size",
            ));
        }
        let first_row = self.row_ids.first().copied().unwrap_or(0);
        let sparse = self
            .row_ids
            .last()
            .is_some_and(|&last| last - first_row + 1 != self.rows);
        let row_bytes = if sparse { self.row_ids.len() * 8 } else { 0 };
        let mut bytes = header(
            self.def,
            self.scalar,
            sparse,
            graph.len() as u64,
            self.rows,
            first_row,
        );
        bytes.reserve(graph.len() + self.exact.len() + row_bytes);
        bytes.extend(graph);
        bytes.extend(self.exact);
        if sparse {
            for row in self.row_ids {
                bytes.extend(row.to_le_bytes());
            }
        }
        Ok(bytes)
    }
}

pub(crate) struct LoadedVectorIndex {
    def: VectorIndexDef,
    scalar: VectorScalar,
    rows: u64,
    first_row: u64,
    /** Stored only when deleted rows leave gaps in the block's physical row range. */
    row_ids: Option<Arc<[u64]>>,
    graph: Arc<[u8]>,
    exact: Arc<[u8]>,
}

impl LoadedVectorIndex {
    pub fn load(def: VectorIndexDef, data_type: &DataType, bytes: &[u8]) -> Result<Self> {
        let scalar = VectorScalar::from_data_type(data_type)?;
        let (rows, graph_len, first_row, sparse) = check_header(def, scalar, bytes)?;
        let graph_end = HEADER
            .checked_add(graph_len)
            .ok_or_else(|| Error::format("vector index graph payload overflows its address"))?;
        if graph_end > bytes.len() {
            return Err(Error::format("vector index graph payload is truncated"));
        }
        let exact_bytes = exact_len(rows, def.dimensions, scalar)?;
        let exact_end = graph_end
            .checked_add(exact_bytes)
            .ok_or_else(|| Error::format("vector index exact payload overflows its address"))?;
        if exact_end > bytes.len() {
            return Err(Error::format(
                "vector index exact payload does not match its dimensions and rows",
            ));
        }
        let exact = &bytes[graph_end..exact_end];
        let trailing = &bytes[exact_end..];
        let row_ids = if sparse {
            let expected_ids = usize::try_from(
                rows.checked_mul(8)
                    .ok_or_else(|| Error::format("vector index row-id payload size overflow"))?,
            )
            .map_err(|_| Error::format("vector index row-id payload is too large"))?;
            if trailing.len() != expected_ids {
                return Err(Error::format(
                    "vector index row-id payload does not match its row count",
                ));
            }
            let mut ids = Vec::with_capacity(rows as usize);
            for chunk in trailing.chunks_exact(8) {
                let row = u64::from_le_bytes(chunk.try_into().expect("eight bytes"));
                if ids.last().is_some_and(|&last| row <= last) {
                    return Err(Error::format(
                        "duplicate or unordered row in vector index payload",
                    ));
                }
                ids.push(row);
            }
            if ids.first().copied() != Some(first_row) {
                return Err(Error::format(
                    "vector index first row does not match its row-id payload",
                ));
            }
            Some(Arc::from(ids))
        } else {
            if !trailing.is_empty() {
                return Err(Error::format(
                    "vector index exact payload does not match its dimensions and rows",
                ));
            }
            None
        };
        let loaded = Self {
            def,
            scalar,
            rows,
            first_row,
            row_ids,
            graph: Arc::from(&bytes[HEADER..graph_end]),
            exact: Arc::from(exact),
        };
        let view = loaded.view()?;
        if view.size() as u64 != rows {
            return Err(Error::format(
                "vector index graph and exact row counts differ",
            ));
        }
        drop(view);
        Ok(loaded)
    }

    pub fn memory_usage(&self) -> usize {
        self.graph.len()
            + self.exact.len()
            + self
                .row_ids
                .as_ref()
                .map_or(0, |ids| std::mem::size_of_val(ids.as_ref()))
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    fn view(&self) -> Result<Index> {
        let index = Index::new(&options(self.def)).map_err(ffi_error(ErrorCode::FormatError))?;
        // SAFETY: the loaded index owns the immutable graph bytes and outlives this local view.
        unsafe {
            index
                .view_from_buffer(self.graph.as_ref())
                .map_err(ffi_error(ErrorCode::FormatError))?;
        }
        Ok(index)
    }

    pub fn search(
        &self,
        query: &[f64],
        count: usize,
        expansion_search: usize,
    ) -> Result<Vec<VectorMatch>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        if query.len() != self.def.dimensions as usize {
            return Err(dimension_error(self.def.dimensions, query.len()));
        }
        let index = self.view()?;
        index.change_expansion_search(expansion_search);
        let matches = if self.def.quantization == VectorQuantization::F64 {
            index
                .search(query, count)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?
        } else {
            let query = query.iter().map(|value| *value as f32).collect::<Vec<_>>();
            index
                .search(&query, count)
                .map_err(ffi_error(ErrorCode::InvalidArgument))?
        };
        Ok(matches
            .keys
            .into_iter()
            .zip(matches.distances)
            .map(|(row, distance)| VectorMatch {
                row,
                distance: f64::from(distance),
            })
            .collect())
    }

    /** Rescore one physical row address with the arithmetic selected once for this block. */
    pub fn distance_for_row(&self, row: u64, query: &[f64], single: bool) -> Result<f64> {
        let ordinal = match &self.row_ids {
            Some(ids) => ids
                .binary_search(&row)
                .map(|index| index as u64)
                .map_err(|_| {
                    Error::format("vector index candidate is outside its exact payload")
                })?,
            None => row
                .checked_sub(self.first_row)
                .filter(|&index| index < self.rows)
                .ok_or_else(|| {
                    Error::format("vector index candidate is outside its exact payload")
                })?,
        };
        self.distance(ordinal, query, single)
    }

    /** Rescore one block-local row with the arithmetic selected once for this block. */
    pub fn distance(&self, row: u64, query: &[f64], single: bool) -> Result<f64> {
        if row >= self.rows || query.len() != self.def.dimensions as usize {
            return Err(Error::format(
                "vector index candidate is outside its exact payload",
            ));
        }
        let dimensions = self.def.dimensions as usize;
        let first = row as usize * dimensions;
        Ok(vector_distance(
            self.def.metric,
            single,
            dimensions,
            |index| self.scalar.read(&self.exact, first + index),
            |index| query[index],
        ))
    }
}

pub(crate) fn reference_numbers(def: VectorIndexDef, query: &Value) -> Result<Vec<f64>> {
    let Value::Array(elements) = query else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector search reference must be an array",
        ));
    };
    if elements.len() != def.dimensions as usize {
        return Err(dimension_error(def.dimensions, elements.len()));
    }
    elements.iter().map(reference_number).collect()
}

pub(crate) fn reference_number(value: &Value) -> Result<f64> {
    match value {
        Value::Float64(value) => Ok(*value),
        Value::Int64(value) => Ok(*value as f64),
        Value::UInt64(value) => Ok(*value as f64),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector reference elements must be native numbers",
        )),
    }
}

pub(crate) fn metric_uses_f32(
    def: VectorIndexDef,
    data_type: &DataType,
    reference_type: &DataType,
) -> Result<bool> {
    let scalar = VectorScalar::from_data_type(data_type)?;
    let DataType::Array(reference_element) = reference_type else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector search reference must be an array",
        ));
    };
    vector_metric_uses_f32(def.metric, &scalar.data_type(), reference_element)
}

pub(crate) fn exact_distance(
    def: VectorIndexDef,
    value: &Value,
    query: &[f64],
    single: bool,
) -> Result<f64> {
    let Value::Array(elements) = value else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector column value must be an array",
        ));
    };
    if elements.len() != def.dimensions as usize || query.len() != elements.len() {
        return Err(dimension_error(def.dimensions, elements.len()));
    }
    let mut value_error = None;
    let distance = vector_distance(
        def.metric,
        single,
        elements.len(),
        |index| {
            float64(&elements[index]).unwrap_or_else(|error| {
                value_error = Some(error);
                0.0
            })
        },
        |index| query[index],
    );
    if let Some(error) = value_error {
        return Err(error);
    }
    Ok(distance)
}

fn exact_len(rows: u64, dimensions: u32, scalar: VectorScalar) -> Result<usize> {
    let elements = rows
        .checked_mul(u64::from(dimensions))
        .ok_or_else(|| Error::format("vector index exact payload size overflow"))?;
    let bytes = elements
        .checked_mul(scalar.size() as u64)
        .ok_or_else(|| Error::format("vector index exact payload size overflow"))?;
    usize::try_from(bytes).map_err(|_| Error::format("vector index exact payload is too large"))
}

fn options(def: VectorIndexDef) -> IndexOptions {
    IndexOptions {
        dimensions: def.dimensions as usize,
        metric: match def.metric {
            VectorMetric::L2Distance => MetricKind::L2sq,
            VectorMetric::CosineDistance => MetricKind::Cos,
            VectorMetric::DotProduct => MetricKind::IP,
        },
        quantization: match def.quantization {
            VectorQuantization::F64 => ScalarKind::F64,
            VectorQuantization::F32 => ScalarKind::F32,
            VectorQuantization::F16 => ScalarKind::F16,
            VectorQuantization::BF16 => ScalarKind::BF16,
            VectorQuantization::I8 => ScalarKind::I8,
            VectorQuantization::B1 => ScalarKind::B1,
        },
        connectivity: def.connectivity as usize,
        expansion_add: def.expansion_add as usize,
        expansion_search: 256,
        multi: false,
    }
}

fn header(
    def: VectorIndexDef,
    scalar: VectorScalar,
    sparse: bool,
    graph_len: u64,
    rows: u64,
    first_row: u64,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER);
    bytes.extend(MAGIC);
    bytes.push(match def.metric {
        VectorMetric::L2Distance => 1,
        VectorMetric::CosineDistance => 2,
        VectorMetric::DotProduct => 3,
    });
    bytes.push(match def.quantization {
        VectorQuantization::F64 => 1,
        VectorQuantization::F32 => 2,
        VectorQuantization::F16 => 3,
        VectorQuantization::BF16 => 4,
        VectorQuantization::I8 => 5,
        VectorQuantization::B1 => 6,
    });
    bytes.push(scalar.tag());
    bytes.push(u8::from(sparse));
    bytes.extend(def.dimensions.to_le_bytes());
    bytes.extend(def.connectivity.to_le_bytes());
    bytes.extend(def.expansion_add.to_le_bytes());
    bytes.extend(graph_len.to_le_bytes());
    bytes.extend(rows.to_le_bytes());
    bytes.extend(first_row.to_le_bytes());
    bytes
}

fn check_header(
    def: VectorIndexDef,
    scalar: VectorScalar,
    bytes: &[u8],
) -> Result<(u64, usize, u64, bool)> {
    if bytes.len() < HEADER || &bytes[..4] != MAGIC {
        return Err(Error::format("invalid vector index header"));
    }
    let sparse = match bytes[7] {
        0 => false,
        1 => true,
        _ => return Err(Error::format("vector index scalar metadata is invalid")),
    };
    if VectorScalar::from_tag(bytes[6])? != scalar {
        return Err(Error::format("vector index scalar metadata is invalid"));
    }
    let expected = header(def, scalar, sparse, 0, 0, 0);
    if bytes[..20] != expected[..20] {
        return Err(Error::format(
            "vector index parameters do not match its catalog generation",
        ));
    }
    let graph_len = u64::from_le_bytes(bytes[20..28].try_into().expect("graph length"));
    let rows = u64::from_le_bytes(bytes[28..36].try_into().expect("row count"));
    let first_row = u64::from_le_bytes(bytes[36..HEADER].try_into().expect("first row"));
    if rows == 0 && (sparse || first_row != 0) {
        return Err(Error::format(
            "vector index empty-block metadata is invalid",
        ));
    }
    let graph_len = usize::try_from(graph_len)
        .map_err(|_| Error::format("vector index graph payload is too large"))?;
    Ok((rows, graph_len, first_row, sparse))
}

fn dimension_error(expected: u32, actual: usize) -> Error {
    Error::new(
        ErrorCode::SizesOfArraysDontMatch,
        format!("vector index requires dimension {expected}, got {actual}"),
    )
}

fn float64(value: &Value) -> Result<f64> {
    match value {
        Value::Float64(value) => Ok(*value),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "vector index elements must be floating-point numbers",
        )),
    }
}

fn float32(value: &Value) -> Result<f32> {
    float64(value).map(|value| value as f32)
}

fn ffi_error<E: std::fmt::Display>(code: ErrorCode) -> impl FnOnce(E) -> Error {
    move |error| Error::new(code, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition() -> VectorIndexDef {
        VectorIndexDef {
            metric: VectorMetric::L2Distance,
            dimensions: 2,
            quantization: VectorQuantization::BF16,
            connectivity: 16,
            expansion_add: 128,
        }
    }

    fn array(values: &[f64]) -> Value {
        Value::Array(
            values
                .iter()
                .map(|value| Value::Float64(*value))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        )
    }

    #[test]
    fn exact_vectors_round_trip_every_source_scalar() {
        for name in ["Float16", "Float32", "Float64", "BFloat16"] {
            let data_type = DataType::from_name(&format!("Array({name})")).unwrap();
            let mut builder = VectorBuilder::new(definition(), &data_type).unwrap();
            builder.push(40, &array(&[1.0, 2.0])).unwrap();
            builder.push(41, &array(&[4.0, 6.0])).unwrap();
            let bytes = builder.finish().unwrap();
            let loaded = LoadedVectorIndex::load(definition(), &data_type, &bytes).unwrap();
            assert_eq!(loaded.rows(), 2);
            assert_eq!(loaded.distance(0, &[1.0, 2.0], false).unwrap(), 0.0);
            assert_eq!(loaded.distance(1, &[1.0, 2.0], false).unwrap(), 5.0);
            assert!(loaded.memory_usage() >= 2 * 2 * loaded.scalar.size());

            let mut truncated = bytes;
            truncated.pop();
            assert_eq!(
                LoadedVectorIndex::load(definition(), &data_type, &truncated)
                    .err()
                    .unwrap()
                    .error_code(),
                ErrorCode::FormatError
            );
        }
    }

    #[test]
    fn payload_metadata_is_validated() {
        let data_type = DataType::from_name("Array(Float32)").unwrap();
        let mut builder = VectorBuilder::new(definition(), &data_type).unwrap();
        builder.push(0, &array(&[1.0, 2.0])).unwrap();
        let bytes = builder.finish().unwrap();
        let mut wrong_dimensions = bytes.clone();
        wrong_dimensions[8..12].copy_from_slice(&3u32.to_le_bytes());
        assert_eq!(
            LoadedVectorIndex::load(definition(), &data_type, &wrong_dimensions)
                .err()
                .unwrap()
                .error_code(),
            ErrorCode::FormatError
        );
        let mut wrong_scalar = bytes;
        wrong_scalar[6] = 1;
        assert_eq!(
            LoadedVectorIndex::load(definition(), &data_type, &wrong_scalar)
                .err()
                .unwrap()
                .error_code(),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn sparse_physical_row_ids_rescore_exact_vectors() {
        let data_type = DataType::from_name("Array(Float64)").unwrap();
        let mut builder = VectorBuilder::new(definition(), &data_type).unwrap();
        builder.push(40, &array(&[1.0, 2.0])).unwrap();
        builder.push(43, &array(&[4.0, 6.0])).unwrap();
        builder.push(50, &array(&[1.0, 5.0])).unwrap();
        let bytes = builder.finish().unwrap();
        let loaded = LoadedVectorIndex::load(definition(), &data_type, &bytes).unwrap();
        assert_eq!(loaded.rows(), 3);
        assert_eq!(
            loaded.distance_for_row(40, &[1.0, 2.0], false).unwrap(),
            0.0
        );
        assert_eq!(
            loaded.distance_for_row(43, &[1.0, 2.0], false).unwrap(),
            5.0
        );
        assert_eq!(
            loaded.distance_for_row(50, &[1.0, 2.0], false).unwrap(),
            3.0
        );
        assert_eq!(
            loaded
                .distance_for_row(41, &[1.0, 2.0], false)
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
        let mut truncated = bytes;
        truncated.pop();
        assert_eq!(
            LoadedVectorIndex::load(definition(), &data_type, &truncated)
                .err()
                .unwrap()
                .error_code(),
            ErrorCode::FormatError
        );
    }
}
