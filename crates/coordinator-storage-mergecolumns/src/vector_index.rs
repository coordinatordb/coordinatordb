/*! Immutable HNSW blocks with row-addressable full-precision vectors. */

use std::sync::Arc;

use coordinator_types::{
    DataType, Error, ErrorCode, Result, Value, VectorIndexDef, VectorMetric, VectorQuantization,
    bf16_from_f64, bf16_to_f32, vector_distance, vector_metric_uses_f32,
};
use usearch::{Index, IndexOptions, MetricKind, ScalarKind};

const MAGIC: &[u8; 4] = b"CVI\x02";
const HEADER: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorScalar {
    F64,
    F32,
    BF16,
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
        }
    }

    fn tag(self) -> u8 {
        match self {
            Self::F64 => 1,
            Self::F32 => 2,
            Self::BF16 => 3,
        }
    }

    fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::F64),
            2 => Ok(Self::F32),
            3 => Ok(Self::BF16),
            _ => Err(Error::format("invalid vector index scalar type")),
        }
    }

    fn size(self) -> usize {
        match self {
            Self::F64 => 8,
            Self::F32 => 4,
            Self::BF16 => 2,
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
        }
    }
}

pub(crate) struct VectorBuilder {
    def: VectorIndexDef,
    scalar: VectorScalar,
    index: Index,
    exact: Vec<u8>,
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
            rows: 0,
        })
    }

    pub fn push(&mut self, row: u64, value: &Value) -> Result<()> {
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
        let mut bytes = header(self.def, self.scalar, graph.len() as u64, self.rows);
        bytes.reserve(graph.len() + self.exact.len());
        bytes.extend(graph);
        bytes.extend(self.exact);
        Ok(bytes)
    }
}

pub(crate) struct LoadedVectorIndex {
    def: VectorIndexDef,
    scalar: VectorScalar,
    rows: u64,
    graph: Arc<[u8]>,
    exact: Arc<[u8]>,
}

impl LoadedVectorIndex {
    pub fn load(def: VectorIndexDef, data_type: &DataType, bytes: &[u8]) -> Result<Self> {
        let scalar = VectorScalar::from_data_type(data_type)?;
        let (rows, graph_len) = check_header(def, scalar, bytes)?;
        let graph_end = HEADER
            .checked_add(graph_len)
            .ok_or_else(|| Error::format("vector index graph payload overflows its address"))?;
        if graph_end > bytes.len() {
            return Err(Error::format("vector index graph payload is truncated"));
        }
        let exact = &bytes[graph_end..];
        if exact.len() != exact_len(rows, def.dimensions, scalar)? {
            return Err(Error::format(
                "vector index exact payload does not match its dimensions and rows",
            ));
        }
        let loaded = Self {
            def,
            scalar,
            rows,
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
        self.graph.len() + self.exact.len()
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

fn header(def: VectorIndexDef, scalar: VectorScalar, graph_len: u64, rows: u64) -> Vec<u8> {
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
    bytes.push(0);
    bytes.extend(def.dimensions.to_le_bytes());
    bytes.extend(def.connectivity.to_le_bytes());
    bytes.extend(def.expansion_add.to_le_bytes());
    bytes.extend(graph_len.to_le_bytes());
    bytes.extend(rows.to_le_bytes());
    bytes.extend([0; 4]);
    bytes
}

fn check_header(def: VectorIndexDef, scalar: VectorScalar, bytes: &[u8]) -> Result<(u64, usize)> {
    if bytes.len() < HEADER || &bytes[..4] != MAGIC {
        return Err(Error::format("invalid vector index header"));
    }
    if VectorScalar::from_tag(bytes[6])? != scalar || bytes[7] != 0 || bytes[36..HEADER] != [0; 4]
    {
        return Err(Error::format("vector index scalar metadata is invalid"));
    }
    let expected = header(def, scalar, 0, 0);
    if bytes[..20] != expected[..20] {
        return Err(Error::format(
            "vector index parameters do not match its catalog generation",
        ));
    }
    let graph_len = u64::from_le_bytes(bytes[20..28].try_into().expect("graph length"));
    let rows = u64::from_le_bytes(bytes[28..36].try_into().expect("row count"));
    let graph_len = usize::try_from(graph_len)
        .map_err(|_| Error::format("vector index graph payload is too large"))?;
    Ok((rows, graph_len))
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
        for name in ["Float32", "Float64", "BFloat16"] {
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
}
