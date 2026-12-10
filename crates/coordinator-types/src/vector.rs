/*! Shared vector-search metrics and index parameters. */

use crate::{DataType, Result, SupertypeMode, least_supertype};

/** A distance or similarity function supported by exact and indexed vector search. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VectorMetric {
    L2Distance,
    CosineDistance,
    DotProduct,
}

impl VectorMetric {
    pub fn name(self) -> &'static str {
        match self {
            Self::L2Distance => "l2_distance",
            Self::CosineDistance => "cosine_distance",
            Self::DotProduct => "dot_product",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "l2_distance" => Some(Self::L2Distance),
            "cosine_distance" => Some(Self::CosineDistance),
            "dot_product" => Some(Self::DotProduct),
            _ => None,
        }
    }

    /** Whether the most similar vector has the greatest value of this metric. */
    pub fn descending(self) -> bool {
        self == Self::DotProduct
    }
}

/** Whether vector functions over these element types accumulate in `Float32`. */
pub fn vector_uses_f32(left: &DataType, right: &DataType) -> Result<bool> {
    vector_metric_uses_f32(VectorMetric::L2Distance, left, right)
}

/** The accumulation width of one metric, including dot product's `BFloat16` arithmetic. */
pub fn vector_metric_uses_f32(
    metric: VectorMetric,
    left: &DataType,
    right: &DataType,
) -> Result<bool> {
    let common = least_supertype(&[left.clone(), right.clone()], SupertypeMode::Strict)?;
    Ok(match common {
        DataType::Float16 | DataType::Float32 => true,
        DataType::BFloat16 => metric != VectorMetric::DotProduct,
        _ => false,
    })
}

/**
 * Evaluate one vector metric with the scalar functions' accumulation semantics.
 * Element readers return the value at a dimension; `single` comes from [`vector_uses_f32`].
 * Equal dimensions are the caller's contract. IEEE NaN and zero-norm behavior is deliberate.
 */
pub fn vector_distance(
    metric: VectorMetric,
    single: bool,
    dimensions: usize,
    mut left: impl FnMut(usize) -> f64,
    mut right: impl FnMut(usize) -> f64,
) -> f64 {
    if single {
        let mut dot = 0.0f32;
        let mut left_norm = 0.0f32;
        let mut right_norm = 0.0f32;
        let mut squared = 0.0f32;
        for index in 0..dimensions {
            let a = left(index) as f32;
            let b = right(index) as f32;
            match metric {
                VectorMetric::L2Distance => squared += (a - b) * (a - b),
                VectorMetric::CosineDistance | VectorMetric::DotProduct => {
                    dot += a * b;
                    if metric == VectorMetric::CosineDistance {
                        left_norm += a * a;
                        right_norm += b * b;
                    }
                }
            }
        }
        return f64::from(match metric {
            VectorMetric::L2Distance => squared.sqrt(),
            VectorMetric::CosineDistance => 1.0 - dot / (left_norm.sqrt() * right_norm.sqrt()),
            VectorMetric::DotProduct => dot,
        });
    }
    let mut dot = 0.0f64;
    let mut left_norm = 0.0f64;
    let mut right_norm = 0.0f64;
    let mut squared = 0.0f64;
    for index in 0..dimensions {
        let a = left(index);
        let b = right(index);
        match metric {
            VectorMetric::L2Distance => squared += (a - b) * (a - b),
            VectorMetric::CosineDistance | VectorMetric::DotProduct => {
                dot += a * b;
                if metric == VectorMetric::CosineDistance {
                    left_norm += a * a;
                    right_norm += b * b;
                }
            }
        }
    }
    match metric {
        VectorMetric::L2Distance => squared.sqrt(),
        VectorMetric::CosineDistance => 1.0 - dot / (left_norm.sqrt() * right_norm.sqrt()),
        VectorMetric::DotProduct => dot,
    }
}

/** The scalar representation stored inside a vector similarity index. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VectorQuantization {
    F64,
    F32,
    F16,
    BF16,
    I8,
    B1,
}

impl VectorQuantization {
    pub fn name(self) -> &'static str {
        match self {
            Self::F64 => "f64",
            Self::F32 => "f32",
            Self::F16 => "f16",
            Self::BF16 => "bf16",
            Self::I8 => "i8",
            Self::B1 => "b1",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "f64" => Some(Self::F64),
            "f32" => Some(Self::F32),
            "f16" => Some(Self::F16),
            "bf16" => Some(Self::BF16),
            "i8" => Some(Self::I8),
            "b1" => Some(Self::B1),
            _ => None,
        }
    }
}

/** Parameters of one HNSW vector similarity index generation. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VectorIndexDef {
    pub metric: VectorMetric,
    pub dimensions: u32,
    pub quantization: VectorQuantization,
    pub connectivity: u32,
    pub expansion_add: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_metric_semantics_cover_zero_norms_and_dot_product() {
        let zero = vector_distance(VectorMetric::CosineDistance, false, 2, |_| 0.0, |_| 0.0);
        assert!(zero.is_nan());
        let dot = vector_distance(
            VectorMetric::DotProduct,
            false,
            3,
            |index| [1.0, 2.0, 3.0][index],
            |index| [4.0, 5.0, 6.0][index],
        );
        assert_eq!(dot, 32.0);
        let l2 = vector_distance(
            VectorMetric::L2Distance,
            false,
            2,
            |index| [1.0, 2.0][index],
            |index| [4.0, 6.0][index],
        );
        assert_eq!(l2, 5.0);
        assert!(!vector_uses_f32(&DataType::Float32, &DataType::Float64).unwrap());
        assert!(vector_uses_f32(&DataType::Float16, &DataType::Float16).unwrap());
        assert!(
            vector_metric_uses_f32(
                VectorMetric::DotProduct,
                &DataType::Float16,
                &DataType::Float16
            )
            .unwrap()
        );
        assert!(vector_uses_f32(&DataType::BFloat16, &DataType::Float32).unwrap());
        assert!(
            !vector_metric_uses_f32(
                VectorMetric::DotProduct,
                &DataType::BFloat16,
                &DataType::BFloat16
            )
            .unwrap()
        );
    }
}
