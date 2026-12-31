/*!
 * Compact quantized vector storage (`SQ8` / `BQ` / `F16` / `BF16` / `F32`) with SIMD
 * distance kernels (NEON on aarch64, AVX2 on x86_64, auto-vectorized scalar fallback).
 *
 * Cosine vectors are L2-normalized before quantization so cosine distance reduces to
 * `1.0 - dot(q, v)` — a single SIMD pass with zero per-candidate norm square roots.
 */

use std::sync::Arc;

use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{
    Error, Result, Value, VectorMetric, VectorQuantization, bf16_from_f64, bf16_to_f32,
    f16_from_f64, f16_to_f64,
};

use crate::codec::value_as_f64;

const QMAGIC: &[u8; 4] = b"VSQ\x01";

/** Quantized vector matrix kept compactly in RAM or paged on disk via [`StoreFile`]. */
pub struct QuantizedVectors {
    pub metric: VectorMetric,
    pub dims: usize,
    pub count: usize,
    pub storage: QuantizedStorage,
}

impl std::fmt::Debug for QuantizedVectors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuantizedVectors")
            .field("metric", &self.metric)
            .field("dims", &self.dims)
            .field("count", &self.count)
            .finish()
    }
}

pub enum QuantizedStorage {
    /** Per-dimension min/scale scalar quantization to `u8` (1 byte/dim). */
    Sq8 {
        mins: Vec<f32>,
        scales: Vec<f32>,
        /** Contiguous `[count * dims]` quantized bytes. */
        codes: Vec<u8>,
        /** `1` if the row vector had zero norm (for cosine NaN handling). */
        zero_norm: Vec<u8>,
    },
    /** Disk-backed `SQ8` (`0 MB` heap on cold start; `pread`s only visited HNSW nodes). */
    DiskSq8 {
        mins: Vec<f32>,
        scales: Vec<f32>,
        file: Arc<dyn StoreFile>,
        codes_off: u64,
        /** Sparse bitmap of zero-norm row IDs (0 bytes allocated when none exist). */
        zero_norm_rows: roaring::RoaringBitmap,
    },
    /** 1-bit binary quantization around per-dimension mean (`ceil(dims/64)` u64 words/row). */
    Bq {
        means: Vec<f32>,
        words_per_vec: usize,
        bits: Vec<u64>,
        zero_norm: Vec<u8>,
    },
    /** Disk-backed `BQ` (`0 MB` heap on cold start; `pread`s only visited HNSW nodes). */
    DiskBq {
        means: Vec<f32>,
        words_per_vec: usize,
        file: Arc<dyn StoreFile>,
        bits_off: u64,
        /** Sparse bitmap of zero-norm row IDs (0 bytes allocated when none exist). */
        zero_norm_rows: roaring::RoaringBitmap,
    },
    /** Raw `f32` (normalized for cosine). */
    F32 { data: Vec<f32>, zero_norm: Vec<u8> },
    /** Disk-backed normalized `F32` (`0 MB` heap on cold start; `pread`s only visited nodes). */
    DiskF32 {
        file: Arc<dyn StoreFile>,
        data_off: u64,
        /** Sparse bitmap of zero-norm row IDs (0 bytes allocated when none exist). */
        zero_norm_rows: roaring::RoaringBitmap,
    },
    /** Raw `f16` bits (`u16`). */
    F16 { data: Vec<u16>, zero_norm: Vec<u8> },
    /** Raw `bf16` bits (`u16`). */
    Bf16 { data: Vec<u16>, zero_norm: Vec<u8> },
}

/** Pre-prepared query representation matching a [`QuantizedVectors`] storage format. */
pub enum PreparedQuery {
    Sq8 {
        /** Query scaled by `scales[d]` for cosine/dot, or raw f32 for L2. */
        scaled_q: Vec<f32>,
        /** Precomputed `sum_d(q[d] * mins[d])` for dot/cosine. */
        min_dot: f32,
        /** Query shifted by `-mins[d]` for fast SIMD L2 (`||(q - mins) - scales * code||^2`). */
        shifted_q: Vec<f32>,
        /** Integer quantized query for pure integer SIMD dot when scales are uniform. */
        q_norm_zero: bool,
    },
    Bq {
        bits: Vec<u64>,
        q_norm_zero: bool,
    },
    F32 {
        data: Vec<f32>,
        q_norm_zero: bool,
    },
}

impl QuantizedVectors {
    /** Approximate heap byte footprint for `MemoryTracker`. */
    pub fn memory_bytes(&self) -> u64 {
        let payload = match &self.storage {
            QuantizedStorage::Sq8 {
                mins,
                scales,
                codes,
                zero_norm,
            } => (mins.len() + scales.len()) * 4 + codes.len() + zero_norm.len(),
            QuantizedStorage::DiskSq8 { mins, scales, .. } => (mins.len() + scales.len()) * 4,
            QuantizedStorage::Bq {
                means,
                bits,
                zero_norm,
                ..
            } => means.len() * 4 + bits.len() * 8 + zero_norm.len(),
            QuantizedStorage::DiskBq { means, .. } => means.len() * 4,
            QuantizedStorage::F32 { data, zero_norm } => data.len() * 4 + zero_norm.len(),
            QuantizedStorage::DiskF32 { .. } => 64,
            QuantizedStorage::F16 { data, zero_norm }
            | QuantizedStorage::Bf16 { data, zero_norm } => data.len() * 2 + zero_norm.len(),
        };
        payload as u64
    }

    /** Build quantized codes from a slice of raw `f32` vectors (`count * dims`). */
    pub fn build_from_f32(
        metric: VectorMetric,
        quant: VectorQuantization,
        dims: usize,
        raw: &[f32],
    ) -> Self {
        let count = raw.len().checked_div(dims).unwrap_or(0);
        let mut zero_norm = vec![0u8; count];

        // Normalize a working copy for Cosine so distance becomes `1.0 - dot(q, v)`.
        // Accumulate squared norms in `f64` so valid finite `f32` vectors with large
        // (`>= 2e19`) or tiny (`<= 1e-20`) magnitudes never overflow/underflow `f32`
        // and get misclassified as zero-norm vectors.
        let normalized_buf: Vec<f32>;
        let src: &[f32] = if metric == VectorMetric::CosineDistance {
            let mut norm = vec![0.0f32; raw.len()];
            for i in 0..count {
                let s = &raw[i * dims..(i + 1) * dims];
                let d = &mut norm[i * dims..(i + 1) * dims];
                let sq = l2_norm_sq_f64(s);
                if sq == 0.0 || !sq.is_finite() {
                    zero_norm[i] = 1;
                } else {
                    let inv = 1.0 / sq.sqrt();
                    for j in 0..dims {
                        d[j] = (f64::from(s[j]) * inv) as f32;
                    }
                }
            }
            normalized_buf = norm;
            &normalized_buf
        } else {
            raw
        };

        let storage = match quant {
            VectorQuantization::I8 => {
                let mut mins = vec![f32::INFINITY; dims];
                let mut maxs = vec![f32::NEG_INFINITY; dims];
                for i in 0..count {
                    if zero_norm[i] != 0 {
                        continue;
                    }
                    let v = &src[i * dims..(i + 1) * dims];
                    for d in 0..dims {
                        let x = v[d];
                        if x < mins[d] {
                            mins[d] = x;
                        }
                        if x > maxs[d] {
                            maxs[d] = x;
                        }
                    }
                }
                let mut scales = vec![0.0f32; dims];
                let mut inv_scales = vec![0.0f64; dims];
                for d in 0..dims {
                    if !mins[d].is_finite() || !maxs[d].is_finite() {
                        mins[d] = 0.0;
                        maxs[d] = 0.0;
                    }
                    // Compute span and reciprocal scale in f64 so large ranges like [-2e38, 2e38]
                    // and tiny subnormal ranges never overflow f32::MAX to INFINITY.
                    let span = f64::from(maxs[d]) - f64::from(mins[d]);
                    if span > 0.0 && span.is_finite() {
                        scales[d] = (span / 255.0) as f32;
                        let inv = 255.0 / span;
                        if inv.is_finite() {
                            inv_scales[d] = inv;
                        }
                    }
                }
                let mut codes = vec![0u8; count * dims];
                for i in 0..count {
                    let v = &src[i * dims..(i + 1) * dims];
                    let dst = &mut codes[i * dims..(i + 1) * dims];
                    for d in 0..dims {
                        let q = ((f64::from(v[d]) - f64::from(mins[d])) * inv_scales[d])
                            .round()
                            .clamp(0.0, 255.0);
                        dst[d] = if q.is_finite() { q as u8 } else { 0 };
                    }
                }
                QuantizedStorage::Sq8 {
                    mins,
                    scales,
                    codes,
                    zero_norm,
                }
            }
            VectorQuantization::B1 => {
                let mut means = vec![0.0f64; dims];
                let mut valid = 0usize;
                for i in 0..count {
                    if zero_norm[i] != 0 {
                        continue;
                    }
                    valid += 1;
                    let v = &src[i * dims..(i + 1) * dims];
                    for d in 0..dims {
                        means[d] += v[d] as f64;
                    }
                }
                let means_f32: Vec<f32> = if valid > 0 {
                    means
                        .into_iter()
                        .map(|m| (m / valid as f64) as f32)
                        .collect()
                } else {
                    vec![0.0; dims]
                };
                let words_per_vec = dims.div_ceil(64);
                let mut bits = vec![0u64; count * words_per_vec];
                for i in 0..count {
                    let v = &src[i * dims..(i + 1) * dims];
                    let dst = &mut bits[i * words_per_vec..(i + 1) * words_per_vec];
                    for d in 0..dims {
                        if v[d] >= means_f32[d] {
                            dst[d >> 6] |= 1u64 << (d & 63);
                        }
                    }
                }
                QuantizedStorage::Bq {
                    means: means_f32,
                    words_per_vec,
                    bits,
                    zero_norm,
                }
            }
            VectorQuantization::F16 => {
                let data: Vec<u16> = src.iter().map(|&x| f16_from_f64(x as f64)).collect();
                QuantizedStorage::F16 { data, zero_norm }
            }
            VectorQuantization::BF16 => {
                let data: Vec<u16> = src.iter().map(|&x| bf16_from_f64(x as f64)).collect();
                QuantizedStorage::Bf16 { data, zero_norm }
            }
            VectorQuantization::F32 | VectorQuantization::F64 => QuantizedStorage::F32 {
                data: src.to_vec(),
                zero_norm,
            },
        };

        Self {
            metric,
            dims,
            count,
            storage,
        }
    }

    /** Prepare a query vector for repeated scoring against rows in `self`. */
    pub fn prepare_query(&self, query_f32: &[f32]) -> PreparedQuery {
        let mut q = query_f32.to_vec();
        let mut q_norm_zero = false;
        if self.metric == VectorMetric::CosineDistance {
            let sq = l2_norm_sq_f64(&q);
            if sq == 0.0 || !sq.is_finite() {
                q_norm_zero = true;
            } else {
                let inv = 1.0 / sq.sqrt();
                for x in &mut q {
                    *x = (f64::from(*x) * inv) as f32;
                }
            }
        }
        match &self.storage {
            QuantizedStorage::Sq8 { mins, scales, .. }
            | QuantizedStorage::DiskSq8 { mins, scales, .. } => {
                let mut scaled_q = Vec::with_capacity(self.dims);
                let mut shifted_q = Vec::with_capacity(self.dims);
                let mut min_dot = 0.0f32;
                for d in 0..self.dims {
                    scaled_q.push(q[d] * scales[d]);
                    shifted_q.push(q[d] - mins[d]);
                    min_dot += q[d] * mins[d];
                }
                PreparedQuery::Sq8 {
                    scaled_q,
                    min_dot,
                    shifted_q,
                    q_norm_zero,
                }
            }
            QuantizedStorage::Bq {
                means,
                words_per_vec,
                ..
            }
            | QuantizedStorage::DiskBq {
                means,
                words_per_vec,
                ..
            } => {
                let mut bits = vec![0u64; *words_per_vec];
                for d in 0..self.dims {
                    if q[d] >= means[d] {
                        bits[d >> 6] |= 1u64 << (d & 63);
                    }
                }
                PreparedQuery::Bq { bits, q_norm_zero }
            }
            QuantizedStorage::F32 { .. }
            | QuantizedStorage::DiskF32 { .. }
            | QuantizedStorage::F16 { .. }
            | QuantizedStorage::Bf16 { .. } => PreparedQuery::F32 {
                data: q,
                q_norm_zero,
            },
        }
    }

    /**
     * Prepare an already-stored row as a [`PreparedQuery`] so HNSW graph construction runs
     * every distance check through the fast 16-wide SIMD `approx_order_distance` kernel.
     */
    pub fn prepare_row_query(&self, row: usize) -> PreparedQuery {
        match &self.storage {
            QuantizedStorage::Sq8 {
                mins,
                scales,
                codes,
                zero_norm,
            } => {
                if zero_norm[row] != 0 {
                    return PreparedQuery::Sq8 {
                        scaled_q: vec![0.0; self.dims],
                        min_dot: 0.0,
                        shifted_q: vec![0.0; self.dims],
                        q_norm_zero: true,
                    };
                }
                let code = &codes[row * self.dims..(row + 1) * self.dims];
                let mut shifted_q = Vec::with_capacity(self.dims);
                let mut scaled_q = Vec::with_capacity(self.dims);
                let mut min_dot = 0.0f32;
                for d in 0..self.dims {
                    let cs = (code[d] as f32) * scales[d];
                    let v = mins[d] + cs;
                    shifted_q.push(cs);
                    scaled_q.push(v * scales[d]);
                    min_dot += v * mins[d];
                }
                PreparedQuery::Sq8 {
                    scaled_q,
                    min_dot,
                    shifted_q,
                    q_norm_zero: false,
                }
            }
            QuantizedStorage::Bq {
                words_per_vec,
                bits,
                zero_norm,
                ..
            } => {
                let start = row * *words_per_vec;
                PreparedQuery::Bq {
                    bits: bits[start..start + *words_per_vec].to_vec(),
                    q_norm_zero: zero_norm[row] != 0,
                }
            }
            QuantizedStorage::F32 { data, zero_norm } => {
                let start = row * self.dims;
                PreparedQuery::F32 {
                    data: data[start..start + self.dims].to_vec(),
                    q_norm_zero: zero_norm[row] != 0,
                }
            }
            QuantizedStorage::F16 { data, zero_norm } => {
                let start = row * self.dims;
                let vec = data[start..start + self.dims]
                    .iter()
                    .map(|&h| f16_to_f64(h) as f32)
                    .collect();
                PreparedQuery::F32 {
                    data: vec,
                    q_norm_zero: zero_norm[row] != 0,
                }
            }
            QuantizedStorage::Bf16 { data, zero_norm } => {
                let start = row * self.dims;
                let vec = data[start..start + self.dims]
                    .iter()
                    .map(|&h| bf16_to_f32(h))
                    .collect();
                PreparedQuery::F32 {
                    data: vec,
                    q_norm_zero: zero_norm[row] != 0,
                }
            }
            QuantizedStorage::DiskSq8 { .. }
            | QuantizedStorage::DiskBq { .. }
            | QuantizedStorage::DiskF32 { .. } => PreparedQuery::F32 {
                data: Vec::new(),
                q_norm_zero: true,
            },
        }
    }

    /**
     * Approximate distance (lower is ALWAYS better, including for `DotProduct` where we
     * return `-dot` internally during graph search).
     */
    #[inline]
    pub fn approx_order_distance(&self, q: &PreparedQuery, row: usize) -> f32 {
        match (&self.storage, q) {
            (
                QuantizedStorage::Sq8 {
                    scales,
                    codes,
                    zero_norm,
                    ..
                },
                PreparedQuery::Sq8 {
                    scaled_q,
                    min_dot,
                    shifted_q,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero || zero_norm[row] != 0 {
                    return f32::INFINITY;
                }
                let code = &codes[row * self.dims..(row + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => {
                        let dot = *min_dot + dot_f32_u8(scaled_q, code);
                        1.0 - dot
                    }
                    VectorMetric::DotProduct => -(*min_dot + dot_f32_u8(scaled_q, code)),
                    VectorMetric::L2Distance => l2_sq_f32_sq8(shifted_q, scales, code),
                }
            }
            (
                QuantizedStorage::DiskSq8 {
                    scales,
                    file,
                    codes_off,
                    zero_norm_rows,
                    ..
                },
                PreparedQuery::Sq8 {
                    scaled_q,
                    min_dot,
                    shifted_q,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero
                    || (!zero_norm_rows.is_empty() && zero_norm_rows.contains(row as u32))
                {
                    return f32::INFINITY;
                }
                let off = *codes_off + (row as u64) * (self.dims as u64);
                let mut stack = [0u8; 2048];
                let mut heap = Vec::new();
                let code: &mut [u8] = if self.dims <= stack.len() {
                    &mut stack[..self.dims]
                } else {
                    heap.resize(self.dims, 0);
                    &mut heap
                };
                if file.read_exact_at(code, off).is_err() {
                    return f32::INFINITY;
                }
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - (*min_dot + dot_f32_u8(scaled_q, code)),
                    VectorMetric::DotProduct => -(*min_dot + dot_f32_u8(scaled_q, code)),
                    VectorMetric::L2Distance => l2_sq_f32_sq8(shifted_q, scales, code),
                }
            }
            (
                QuantizedStorage::Bq {
                    words_per_vec,
                    bits,
                    zero_norm,
                    ..
                },
                PreparedQuery::Bq {
                    bits: qbits,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero || zero_norm[row] != 0 {
                    return f32::INFINITY;
                }
                let base = row * *words_per_vec;
                let mut h = 0u32;
                for w in 0..*words_per_vec {
                    h += (qbits[w] ^ bits[base + w]).count_ones();
                }
                h as f32
            }
            (
                QuantizedStorage::DiskBq {
                    words_per_vec,
                    file,
                    bits_off,
                    zero_norm_rows,
                    ..
                },
                PreparedQuery::Bq {
                    bits: qbits,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero
                    || (!zero_norm_rows.is_empty() && zero_norm_rows.contains(row as u32))
                {
                    return f32::INFINITY;
                }
                let wpv = *words_per_vec;
                let byte_len = wpv * 8;
                let off = *bits_off + (row as u64) * (byte_len as u64);
                let mut stack = [0u64; 64];
                let mut heap = Vec::new();
                let words: &mut [u64] = if wpv <= stack.len() {
                    &mut stack[..wpv]
                } else {
                    heap.resize(wpv, 0);
                    &mut heap
                };
                #[cfg(target_endian = "little")]
                {
                    // SAFETY: `words` holds `wpv` initialized `u64`s (`byte_len == wpv * 8`),
                    // `u8` has alignment 1, and every bit pattern is valid for `u64`.
                    let bytes = unsafe {
                        std::slice::from_raw_parts_mut(words.as_mut_ptr().cast::<u8>(), byte_len)
                    };
                    if file.read_exact_at(bytes, off).is_err() {
                        return f32::INFINITY;
                    }
                }
                #[cfg(not(target_endian = "little"))]
                {
                    let mut raw = vec![0u8; byte_len];
                    if file.read_exact_at(&mut raw, off).is_err() {
                        return f32::INFINITY;
                    }
                    for (w, c) in words.iter_mut().zip(raw.as_chunks::<8>().0) {
                        *w = u64::from_le_bytes(*c);
                    }
                }
                let mut h = 0u32;
                for w in 0..wpv {
                    h += (qbits[w] ^ words[w]).count_ones();
                }
                h as f32
            }
            (
                QuantizedStorage::F32 { data, zero_norm },
                PreparedQuery::F32 {
                    data: qdata,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero || zero_norm[row] != 0 {
                    return f32::INFINITY;
                }
                let v = &data[row * self.dims..(row + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_f32(qdata, v),
                    VectorMetric::DotProduct => -dot_f32(qdata, v),
                    VectorMetric::L2Distance => l2_sq_f32(qdata, v),
                }
            }
            (
                QuantizedStorage::DiskF32 {
                    file,
                    data_off,
                    zero_norm_rows,
                },
                PreparedQuery::F32 {
                    data: qdata,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero
                    || (!zero_norm_rows.is_empty() && zero_norm_rows.contains(row as u32))
                {
                    return f32::INFINITY;
                }
                let byte_len = self.dims * 4;
                let off = *data_off + (row as u64) * (byte_len as u64);
                let mut stack = [0.0f32; 512];
                let mut heap = Vec::new();
                let v: &mut [f32] = if self.dims <= stack.len() {
                    &mut stack[..self.dims]
                } else {
                    heap.resize(self.dims, 0.0);
                    &mut heap
                };
                #[cfg(target_endian = "little")]
                {
                    // SAFETY: `v` holds `self.dims` initialized `f32`s (`byte_len == dims * 4`),
                    // `u8` has alignment 1, and every bit pattern is valid for `f32`.
                    let bytes = unsafe {
                        std::slice::from_raw_parts_mut(v.as_mut_ptr().cast::<u8>(), byte_len)
                    };
                    if file.read_exact_at(bytes, off).is_err() {
                        return f32::INFINITY;
                    }
                }
                #[cfg(not(target_endian = "little"))]
                {
                    let mut raw = vec![0u8; byte_len];
                    if file.read_exact_at(&mut raw, off).is_err() {
                        return f32::INFINITY;
                    }
                    for (dst, c) in v.iter_mut().zip(raw.as_chunks::<4>().0) {
                        *dst = f32::from_le_bytes(*c);
                    }
                }
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_f32(qdata, v),
                    VectorMetric::DotProduct => -dot_f32(qdata, v),
                    VectorMetric::L2Distance => l2_sq_f32(qdata, v),
                }
            }
            (
                QuantizedStorage::F16 { data, zero_norm },
                PreparedQuery::F32 {
                    data: qdata,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero || zero_norm[row] != 0 {
                    return f32::INFINITY;
                }
                let v = &data[row * self.dims..(row + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_f32_f16(qdata, v),
                    VectorMetric::DotProduct => -dot_f32_f16(qdata, v),
                    VectorMetric::L2Distance => l2_sq_f32_f16(qdata, v),
                }
            }
            (
                QuantizedStorage::Bf16 { data, zero_norm },
                PreparedQuery::F32 {
                    data: qdata,
                    q_norm_zero,
                },
            ) => {
                if *q_norm_zero || zero_norm[row] != 0 {
                    return f32::INFINITY;
                }
                let v = &data[row * self.dims..(row + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_f32_bf16(qdata, v),
                    VectorMetric::DotProduct => -dot_f32_bf16(qdata, v),
                    VectorMetric::L2Distance => l2_sq_f32_bf16(qdata, v),
                }
            }
            _ => f32::INFINITY,
        }
    }

    /** Pairwise distance between two stored vectors (used during graph construction). */
    #[inline]
    pub fn pair_order_distance(&self, a: usize, b: usize) -> f32 {
        match &self.storage {
            QuantizedStorage::Sq8 {
                mins,
                scales,
                codes,
                zero_norm,
            } => {
                if zero_norm[a] != 0 || zero_norm[b] != 0 {
                    return f32::INFINITY;
                }
                let ca = &codes[a * self.dims..(a + 1) * self.dims];
                let cb = &codes[b * self.dims..(b + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_sq8_pair(mins, scales, ca, cb),
                    VectorMetric::DotProduct => -dot_sq8_pair(mins, scales, ca, cb),
                    VectorMetric::L2Distance => l2_sq_sq8_pair(scales, ca, cb),
                }
            }
            QuantizedStorage::Bq {
                words_per_vec,
                bits,
                zero_norm,
                ..
            } => {
                if zero_norm[a] != 0 || zero_norm[b] != 0 {
                    return f32::INFINITY;
                }
                let ba = &bits[a * *words_per_vec..(a + 1) * *words_per_vec];
                let bb = &bits[b * *words_per_vec..(b + 1) * *words_per_vec];
                let mut h = 0u32;
                for w in 0..*words_per_vec {
                    h += (ba[w] ^ bb[w]).count_ones();
                }
                h as f32
            }
            QuantizedStorage::F32 { data, zero_norm } => {
                if zero_norm[a] != 0 || zero_norm[b] != 0 {
                    return f32::INFINITY;
                }
                let va = &data[a * self.dims..(a + 1) * self.dims];
                let vb = &data[b * self.dims..(b + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_f32(va, vb),
                    VectorMetric::DotProduct => -dot_f32(va, vb),
                    VectorMetric::L2Distance => l2_sq_f32(va, vb),
                }
            }
            QuantizedStorage::F16 { data, zero_norm } => {
                if zero_norm[a] != 0 || zero_norm[b] != 0 {
                    return f32::INFINITY;
                }
                let va = &data[a * self.dims..(a + 1) * self.dims];
                let vb = &data[b * self.dims..(b + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_f16_pair(va, vb),
                    VectorMetric::DotProduct => -dot_f16_pair(va, vb),
                    VectorMetric::L2Distance => l2_sq_f16_pair(va, vb),
                }
            }
            QuantizedStorage::Bf16 { data, zero_norm } => {
                if zero_norm[a] != 0 || zero_norm[b] != 0 {
                    return f32::INFINITY;
                }
                let va = &data[a * self.dims..(a + 1) * self.dims];
                let vb = &data[b * self.dims..(b + 1) * self.dims];
                match self.metric {
                    VectorMetric::CosineDistance => 1.0 - dot_bf16_pair(va, vb),
                    VectorMetric::DotProduct => -dot_bf16_pair(va, vb),
                    VectorMetric::L2Distance => l2_sq_bf16_pair(va, vb),
                }
            }
            QuantizedStorage::DiskSq8 { .. }
            | QuantizedStorage::DiskBq { .. }
            | QuantizedStorage::DiskF32 { .. } => f32::INFINITY,
        }
    }

    /** Serialize quantized vectors to bytes with CRC32C trailer. */
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.memory_bytes() as usize + 32);
        out.extend_from_slice(QMAGIC);
        out.push(metric_tag(self.metric));
        out.extend_from_slice(&(self.dims as u32).to_le_bytes());
        out.extend_from_slice(&(self.count as u32).to_le_bytes());
        match &self.storage {
            QuantizedStorage::Sq8 {
                mins,
                scales,
                codes,
                zero_norm,
            } => {
                out.push(1);
                for &m in mins {
                    out.extend_from_slice(&m.to_le_bytes());
                }
                for &s in scales {
                    out.extend_from_slice(&s.to_le_bytes());
                }
                out.extend_from_slice(codes);
                out.extend_from_slice(zero_norm);
            }
            QuantizedStorage::Bq {
                means,
                words_per_vec,
                bits,
                zero_norm,
            } => {
                out.push(2);
                out.extend_from_slice(&(*words_per_vec as u32).to_le_bytes());
                for &m in means {
                    out.extend_from_slice(&m.to_le_bytes());
                }
                for &w in bits {
                    out.extend_from_slice(&w.to_le_bytes());
                }
                out.extend_from_slice(zero_norm);
            }
            QuantizedStorage::F32 { data, zero_norm } => {
                out.push(3);
                for &x in data {
                    out.extend_from_slice(&x.to_le_bytes());
                }
                out.extend_from_slice(zero_norm);
            }
            QuantizedStorage::F16 { data, zero_norm } => {
                out.push(4);
                for &x in data {
                    out.extend_from_slice(&x.to_le_bytes());
                }
                out.extend_from_slice(zero_norm);
            }
            QuantizedStorage::Bf16 { data, zero_norm } => {
                out.push(5);
                for &x in data {
                    out.extend_from_slice(&x.to_le_bytes());
                }
                out.extend_from_slice(zero_norm);
            }
            QuantizedStorage::DiskSq8 { .. }
            | QuantizedStorage::DiskBq { .. }
            | QuantizedStorage::DiskF32 { .. } => {
                unreachable!("Disk-backed QuantizedStorage is read-only")
            }
        }
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /**
     * Instant zero-allocation disk-backed open of `vquant.bin` (~0.02 ms, 0 MB heap RSS):
     * reads ONLY the 14-byte header + tiny per-dimension metadata (`mins`/`scales`/`means`),
     * leaving the vector codes strictly on disk for on-demand `pread` during cold HNSW queries!
     */
    pub fn open_disk(files: &dyn FileStore, path: &str) -> Result<Self> {
        Self::open_disk_inner(files, path, 8 << 20)
    }

    /** Strictly disk-backed open (0 MB heap even for <= 8 MiB files, used when startup RAM budget is full). */
    pub fn open_disk_strict(files: &dyn FileStore, path: &str) -> Result<Self> {
        Self::open_disk_inner(files, path, 0)
    }

    fn open_disk_inner(files: &dyn FileStore, path: &str, ram_cap: u64) -> Result<Self> {
        let file = files.open_read(path)?;
        let file_len = file.len()?;
        if file_len < 18 {
            return Err(Error::format("truncated VectorStore quantized file"));
        }
        // Segments up to `ram_cap` load sequentially faster (~0.8ms) than ~4,000 random HNSW preads;
        // larger segments use zero-RAM disk paging.
        if file_len <= ram_cap {
            return Self::open(files, path);
        }
        let mut hdr = [0u8; 14];
        file.read_exact_at(&mut hdr, 0)?;
        if &hdr[..4] != QMAGIC {
            return Err(Error::format("invalid VectorStore quantized file magic"));
        }
        let metric = metric_from_tag(hdr[4])?;
        let dims = u32::from_le_bytes([hdr[5], hdr[6], hdr[7], hdr[8]]) as usize;
        let count = u32::from_le_bytes([hdr[9], hdr[10], hdr[11], hdr[12]]) as usize;
        let kind = hdr[13];
        let mut off = 14u64;
        let mut dummy_crc = 0u32;

        let storage = match kind {
            1 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let mins = read_f32_direct(file.as_ref(), &mut off, dims, &mut dummy_crc)?;
                let scales = read_f32_direct(file.as_ref(), &mut off, dims, &mut dummy_crc)?;
                let codes_off = off;
                let zero_norm_rows = if metric == VectorMetric::CosineDistance {
                    read_zero_norm_bitmap(file.as_ref(), layout.zero_norm_off, count)?
                } else {
                    roaring::RoaringBitmap::new()
                };
                QuantizedStorage::DiskSq8 {
                    mins,
                    scales,
                    file,
                    codes_off,
                    zero_norm_rows,
                }
            }
            2 => {
                if file_len < 22 {
                    return Err(Error::format("truncated VectorStore BQ quantized file"));
                }
                let mut wpv_b = [0u8; 4];
                file.read_exact_at(&mut wpv_b, off)?;
                off += 4;
                let wpv = u32::from_le_bytes(wpv_b) as usize;
                let layout = validate_quantized_layout(kind, dims, count, Some(wpv), file_len)?;
                let means = read_f32_direct(file.as_ref(), &mut off, dims, &mut dummy_crc)?;
                let bits_off = off;
                let zero_norm_rows = if metric == VectorMetric::CosineDistance {
                    read_zero_norm_bitmap(file.as_ref(), layout.zero_norm_off, count)?
                } else {
                    roaring::RoaringBitmap::new()
                };
                QuantizedStorage::DiskBq {
                    means,
                    words_per_vec: wpv,
                    file,
                    bits_off,
                    zero_norm_rows,
                }
            }
            3 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data_off = off;
                let zero_norm_rows = if metric == VectorMetric::CosineDistance {
                    read_zero_norm_bitmap(file.as_ref(), layout.zero_norm_off, count)?
                } else {
                    roaring::RoaringBitmap::new()
                };
                QuantizedStorage::DiskF32 {
                    file,
                    data_off,
                    zero_norm_rows,
                }
            }
            _ => return Self::open(files, path),
        };

        Ok(Self {
            metric,
            dims,
            count,
            storage,
        })
    }

    /** Whether this handle is currently disk-backed (not yet promoted into RAM). */
    #[inline]
    pub fn is_disk_backed(&self) -> bool {
        matches!(
            self.storage,
            QuantizedStorage::DiskSq8 { .. }
                | QuantizedStorage::DiskBq { .. }
                | QuantizedStorage::DiskF32 { .. }
        )
    }

    /**
     * Open and decode `vquant.bin` directly into the destination vectors via positioned
     * reads — ZERO double-buffer allocation and ZERO extra `memcpy`, while still verifying
     * the full CRC32C checksum!
     */
    pub fn open(files: &dyn FileStore, path: &str) -> Result<Self> {
        let file = files.open_read(path)?;
        let file_len = file.len()?;
        if file_len < 18 {
            return Err(Error::format("truncated VectorStore quantized file"));
        }
        let mut hdr = [0u8; 14];
        file.read_exact_at(&mut hdr, 0)?;
        if &hdr[..4] != QMAGIC {
            return Err(Error::format("invalid VectorStore quantized file magic"));
        }
        let mut crc = crc32c::crc32c(&hdr);
        let metric = metric_from_tag(hdr[4])?;
        let dims = u32::from_le_bytes([hdr[5], hdr[6], hdr[7], hdr[8]]) as usize;
        let count = u32::from_le_bytes([hdr[9], hdr[10], hdr[11], hdr[12]]) as usize;
        let kind = hdr[13];
        let mut off = 14u64;

        let storage = match kind {
            1 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let mins = read_f32_direct(file.as_ref(), &mut off, dims, &mut crc)?;
                let scales = read_f32_direct(file.as_ref(), &mut off, dims, &mut crc)?;
                let codes =
                    read_bytes_direct(file.as_ref(), &mut off, layout.elem_count, &mut crc)?;
                let zero_norm = read_bytes_direct(file.as_ref(), &mut off, count, &mut crc)?;
                QuantizedStorage::Sq8 {
                    mins,
                    scales,
                    codes,
                    zero_norm,
                }
            }
            2 => {
                if file_len < 22 {
                    return Err(Error::format("truncated VectorStore BQ quantized file"));
                }
                let mut wpv_b = [0u8; 4];
                file.read_exact_at(&mut wpv_b, off)?;
                off += 4;
                crc = crc32c::crc32c_append(crc, &wpv_b);
                let wpv = u32::from_le_bytes(wpv_b) as usize;
                let layout = validate_quantized_layout(kind, dims, count, Some(wpv), file_len)?;
                let means = read_f32_direct(file.as_ref(), &mut off, dims, &mut crc)?;
                let bits = read_u64_direct(file.as_ref(), &mut off, layout.elem_count, &mut crc)?;
                let zero_norm = read_bytes_direct(file.as_ref(), &mut off, count, &mut crc)?;
                QuantizedStorage::Bq {
                    means,
                    words_per_vec: wpv,
                    bits,
                    zero_norm,
                }
            }
            3 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data = read_f32_direct(file.as_ref(), &mut off, layout.elem_count, &mut crc)?;
                let zero_norm = read_bytes_direct(file.as_ref(), &mut off, count, &mut crc)?;
                QuantizedStorage::F32 { data, zero_norm }
            }
            4 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data = read_u16_direct(file.as_ref(), &mut off, layout.elem_count, &mut crc)?;
                let zero_norm = read_bytes_direct(file.as_ref(), &mut off, count, &mut crc)?;
                QuantizedStorage::F16 { data, zero_norm }
            }
            5 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data = read_u16_direct(file.as_ref(), &mut off, layout.elem_count, &mut crc)?;
                let zero_norm = read_bytes_direct(file.as_ref(), &mut off, count, &mut crc)?;
                QuantizedStorage::Bf16 { data, zero_norm }
            }
            _ => return Err(Error::format("invalid quantized storage tag")),
        };

        let mut trailer = [0u8; 4];
        file.read_exact_at(&mut trailer, off)?;
        let want_crc = u32::from_le_bytes(trailer);
        if crc != want_crc {
            return Err(Error::new(
                coordinator_types::ErrorCode::ChecksumDoesntMatch,
                "VectorStore quantized vectors checksum mismatch",
            ));
        }

        Ok(Self {
            metric,
            dims,
            count,
            storage,
        })
    }

    /** Decode serialized quantized vectors. */
    #[allow(dead_code)]
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 18 || &bytes[..4] != QMAGIC {
            return Err(Error::format("invalid VectorStore quantized file magic"));
        }
        let payload = &bytes[..bytes.len() - 4];
        let want_crc_bytes: [u8; 4] = bytes[bytes.len() - 4..]
            .try_into()
            .map_err(|_| Error::format("truncated VectorStore quantized file trailer"))?;
        let want_crc = u32::from_le_bytes(want_crc_bytes);
        if crc32c::crc32c(payload) != want_crc {
            return Err(Error::new(
                coordinator_types::ErrorCode::ChecksumDoesntMatch,
                "VectorStore quantized vectors checksum mismatch",
            ));
        }
        let metric = metric_from_tag(payload[4])?;
        let dims = u32::from_le_bytes([payload[5], payload[6], payload[7], payload[8]]) as usize;
        let count =
            u32::from_le_bytes([payload[9], payload[10], payload[11], payload[12]]) as usize;
        let kind = payload[13];
        let file_len = bytes.len() as u64;
        let mut pos = 14usize;
        let storage = match kind {
            1 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let mins = read_f32_vec(payload, &mut pos, dims)?;
                let scales = read_f32_vec(payload, &mut pos, dims)?;
                let codes = read_bytes(payload, &mut pos, layout.elem_count)?.to_vec();
                let zero_norm = read_bytes(payload, &mut pos, count)?.to_vec();
                QuantizedStorage::Sq8 {
                    mins,
                    scales,
                    codes,
                    zero_norm,
                }
            }
            2 => {
                let wpv_bytes: [u8; 4] = read_bytes(payload, &mut pos, 4)?
                    .try_into()
                    .map_err(|_| Error::format("truncated VectorStore BQ header"))?;
                let wpv = u32::from_le_bytes(wpv_bytes) as usize;
                let layout = validate_quantized_layout(kind, dims, count, Some(wpv), file_len)?;
                let means = read_f32_vec(payload, &mut pos, dims)?;
                let bits = read_u64_vec(payload, &mut pos, layout.elem_count)?;
                let zero_norm = read_bytes(payload, &mut pos, count)?.to_vec();
                QuantizedStorage::Bq {
                    means,
                    words_per_vec: wpv,
                    bits,
                    zero_norm,
                }
            }
            3 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data = read_f32_vec(payload, &mut pos, layout.elem_count)?;
                let zero_norm = read_bytes(payload, &mut pos, count)?.to_vec();
                QuantizedStorage::F32 { data, zero_norm }
            }
            4 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data = read_u16_vec(payload, &mut pos, layout.elem_count)?;
                let zero_norm = read_bytes(payload, &mut pos, count)?.to_vec();
                QuantizedStorage::F16 { data, zero_norm }
            }
            5 => {
                let layout = validate_quantized_layout(kind, dims, count, None, file_len)?;
                let data = read_u16_vec(payload, &mut pos, layout.elem_count)?;
                let zero_norm = read_bytes(payload, &mut pos, count)?.to_vec();
                QuantizedStorage::Bf16 { data, zero_norm }
            }
            _ => return Err(Error::format("invalid quantized storage tag")),
        };
        if pos != payload.len() {
            return Err(Error::format(
                "VectorStore quantized payload has unexpected trailing bytes",
            ));
        }
        Ok(Self {
            metric,
            dims,
            count,
            storage,
        })
    }
}

/** Scan persisted `zero_norm` flags into a sparse RoaringBitmap (0 bytes when all vectors are non-zero). */
fn read_zero_norm_bitmap(
    file: &dyn StoreFile,
    zero_norm_off: u64,
    count: usize,
) -> Result<roaring::RoaringBitmap> {
    let mut bm = roaring::RoaringBitmap::new();
    const CHUNK: usize = 64 * 1024;
    let mut buf = vec![0u8; count.min(CHUNK)];
    let mut pos = 0usize;
    while pos < count {
        let take = (count - pos).min(buf.len());
        file.read_exact_at(&mut buf[..take], zero_norm_off + pos as u64)?;
        for (i, &flag) in buf[..take].iter().enumerate() {
            if flag != 0 {
                bm.insert((pos + i) as u32);
            }
        }
        pos += take;
    }
    Ok(bm)
}

/** Extract query values as `Vec<f32>` and `Vec<f64>` from a `Value::Array`. */
pub fn extract_query_vectors(value: &Value, dims: usize) -> Result<(Vec<f32>, Vec<f64>)> {
    let Value::Array(items) = value else {
        return Err(Error::new(
            coordinator_types::ErrorCode::IllegalTypeOfArgument,
            "vector reference must be an Array",
        ));
    };
    if items.len() != dims {
        return Err(Error::new(
            coordinator_types::ErrorCode::IllegalTypeOfArgument,
            format!(
                "vector query dimension mismatch: expected {dims}, got {}",
                items.len()
            ),
        ));
    }
    let mut f32s = Vec::with_capacity(dims);
    let mut f64s = Vec::with_capacity(dims);
    for item in items.iter() {
        let v = value_as_f64(item)?;
        f32s.push(v as f32);
        f64s.push(v);
    }
    Ok((f32s, f64s))
}

#[inline]
pub fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    {
        if a.len() >= 8 && a.len() == b.len() {
            // SAFETY: NEON is baseline on `aarch64`, and `a.len() == b.len()`.
            return unsafe { dot_f32_neon(a, b) };
        }
    }
    let mut sum = 0.0f32;
    for i in 0..a.len() {
        sum += a[i] * b[i];
    }
    sum
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_f32_neon(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; every loop guard bounds `i + k <= len`
    // before reading `k` elements, and the tail loop checks `i < len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        let mut acc2 = vdupq_n_f32(0.0);
        let mut acc3 = vdupq_n_f32(0.0);
        while i + 16 <= len {
            acc0 = vfmaq_f32(
                acc0,
                vld1q_f32(a.as_ptr().add(i)),
                vld1q_f32(b.as_ptr().add(i)),
            );
            acc1 = vfmaq_f32(
                acc1,
                vld1q_f32(a.as_ptr().add(i + 4)),
                vld1q_f32(b.as_ptr().add(i + 4)),
            );
            acc2 = vfmaq_f32(
                acc2,
                vld1q_f32(a.as_ptr().add(i + 8)),
                vld1q_f32(b.as_ptr().add(i + 8)),
            );
            acc3 = vfmaq_f32(
                acc3,
                vld1q_f32(a.as_ptr().add(i + 12)),
                vld1q_f32(b.as_ptr().add(i + 12)),
            );
            i += 16;
        }
        acc0 = vaddq_f32(acc0, acc2);
        acc1 = vaddq_f32(acc1, acc3);
        while i + 8 <= len {
            acc0 = vfmaq_f32(
                acc0,
                vld1q_f32(a.as_ptr().add(i)),
                vld1q_f32(b.as_ptr().add(i)),
            );
            acc1 = vfmaq_f32(
                acc1,
                vld1q_f32(a.as_ptr().add(i + 4)),
                vld1q_f32(b.as_ptr().add(i + 4)),
            );
            i += 8;
        }
        let mut acc = vaddq_f32(acc0, acc1);
        while i + 4 <= len {
            acc = vfmaq_f32(
                acc,
                vld1q_f32(a.as_ptr().add(i)),
                vld1q_f32(b.as_ptr().add(i)),
            );
            i += 4;
        }
        let mut sum = vaddvq_f32(acc);
        while i < len {
            sum += *a.get_unchecked(i) * *b.get_unchecked(i);
            i += 1;
        }
        sum
    }
}

#[inline]
pub fn dot_f32_u8(scaled_q: &[f32], code: &[u8]) -> f32 {
    debug_assert_eq!(scaled_q.len(), code.len());
    #[cfg(target_arch = "aarch64")]
    {
        if scaled_q.len() >= 8 && scaled_q.len() == code.len() {
            // SAFETY: NEON is baseline on `aarch64`, and `scaled_q.len() == code.len()`.
            return unsafe { dot_f32_u8_neon(scaled_q, code) };
        }
    }
    let mut sum = 0.0f32;
    for i in 0..scaled_q.len() {
        sum += scaled_q[i] * (code[i] as f32);
    }
    sum
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_f32_u8_neon(scaled_q: &[f32], code: &[u8]) -> f32 {
    use std::arch::aarch64::*;
    let len = scaled_q.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `scaled_q.len() == code.len() == len`; every loop guard bounds
    // all SIMD loads and scalar tail accesses within `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        let mut acc2 = vdupq_n_f32(0.0);
        let mut acc3 = vdupq_n_f32(0.0);
        while i + 16 <= len {
            let c16 = vld1q_u8(code.as_ptr().add(i));
            let lo16 = vmovl_u8(vget_low_u8(c16));
            let hi16 = vmovl_u8(vget_high_u8(c16));
            let f0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(lo16)));
            let f1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(lo16)));
            let f2 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(hi16)));
            let f3 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(hi16)));
            acc0 = vfmaq_f32(acc0, vld1q_f32(scaled_q.as_ptr().add(i)), f0);
            acc1 = vfmaq_f32(acc1, vld1q_f32(scaled_q.as_ptr().add(i + 4)), f1);
            acc2 = vfmaq_f32(acc2, vld1q_f32(scaled_q.as_ptr().add(i + 8)), f2);
            acc3 = vfmaq_f32(acc3, vld1q_f32(scaled_q.as_ptr().add(i + 12)), f3);
            i += 16;
        }
        acc0 = vaddq_f32(acc0, acc2);
        acc1 = vaddq_f32(acc1, acc3);
        while i + 8 <= len {
            let c8 = vld1_u8(code.as_ptr().add(i));
            let c16 = vmovl_u8(c8);
            let f_lo = vcvtq_f32_u32(vmovl_u16(vget_low_u16(c16)));
            let f_hi = vcvtq_f32_u32(vmovl_u16(vget_high_u16(c16)));
            acc0 = vfmaq_f32(acc0, vld1q_f32(scaled_q.as_ptr().add(i)), f_lo);
            acc1 = vfmaq_f32(acc1, vld1q_f32(scaled_q.as_ptr().add(i + 4)), f_hi);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            sum += *scaled_q.get_unchecked(i) * (*code.get_unchecked(i) as f32);
            i += 1;
        }
        sum
    }
}

#[inline]
fn dot_sq8_pair(mins: &[f32], scales: &[f32], ca: &[u8], cb: &[u8]) -> f32 {
    #[cfg(target_arch = "aarch64")]
    {
        if mins.len() >= 8
            && scales.len() == mins.len()
            && ca.len() == mins.len()
            && cb.len() == mins.len()
        {
            // SAFETY: NEON is baseline on `aarch64`, and all four slices share `mins.len()`.
            return unsafe { dot_sq8_pair_neon(mins, scales, ca, cb) };
        }
    }
    let mut dot = 0.0f32;
    for d in 0..mins.len() {
        let va = mins[d] + (ca[d] as f32) * scales[d];
        let vb = mins[d] + (cb[d] as f32) * scales[d];
        dot += va * vb;
    }
    dot
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_sq8_pair_neon(mins: &[f32], scales: &[f32], ca: &[u8], cb: &[u8]) -> f32 {
    use std::arch::aarch64::*;
    let len = mins.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `mins`, `scales`, `ca`, and `cb` all have length `len`; loop
    // guards keep every SIMD load and scalar tail index strictly inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        let mut acc2 = vdupq_n_f32(0.0);
        let mut acc3 = vdupq_n_f32(0.0);
        while i + 16 <= len {
            let a16 = vld1q_u8(ca.as_ptr().add(i));
            let b16 = vld1q_u8(cb.as_ptr().add(i));
            let alo = vmovl_u8(vget_low_u8(a16));
            let ahi = vmovl_u8(vget_high_u8(a16));
            let blo = vmovl_u8(vget_low_u8(b16));
            let bhi = vmovl_u8(vget_high_u8(b16));
            let fa0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(alo)));
            let fa1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(alo)));
            let fa2 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(ahi)));
            let fa3 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(ahi)));
            let fb0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(blo)));
            let fb1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(blo)));
            let fb2 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(bhi)));
            let fb3 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(bhi)));
            let m0 = vld1q_f32(mins.as_ptr().add(i));
            let m1 = vld1q_f32(mins.as_ptr().add(i + 4));
            let m2 = vld1q_f32(mins.as_ptr().add(i + 8));
            let m3 = vld1q_f32(mins.as_ptr().add(i + 12));
            let s0 = vld1q_f32(scales.as_ptr().add(i));
            let s1 = vld1q_f32(scales.as_ptr().add(i + 4));
            let s2 = vld1q_f32(scales.as_ptr().add(i + 8));
            let s3 = vld1q_f32(scales.as_ptr().add(i + 12));
            acc0 = vfmaq_f32(acc0, vfmaq_f32(m0, fa0, s0), vfmaq_f32(m0, fb0, s0));
            acc1 = vfmaq_f32(acc1, vfmaq_f32(m1, fa1, s1), vfmaq_f32(m1, fb1, s1));
            acc2 = vfmaq_f32(acc2, vfmaq_f32(m2, fa2, s2), vfmaq_f32(m2, fb2, s2));
            acc3 = vfmaq_f32(acc3, vfmaq_f32(m3, fa3, s3), vfmaq_f32(m3, fb3, s3));
            i += 16;
        }
        acc0 = vaddq_f32(acc0, acc2);
        acc1 = vaddq_f32(acc1, acc3);
        while i + 8 <= len {
            let a16 = vmovl_u8(vld1_u8(ca.as_ptr().add(i)));
            let b16 = vmovl_u8(vld1_u8(cb.as_ptr().add(i)));
            let fa0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(a16)));
            let fa1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(a16)));
            let fb0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(b16)));
            let fb1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(b16)));
            let m0 = vld1q_f32(mins.as_ptr().add(i));
            let m1 = vld1q_f32(mins.as_ptr().add(i + 4));
            let s0 = vld1q_f32(scales.as_ptr().add(i));
            let s1 = vld1q_f32(scales.as_ptr().add(i + 4));
            acc0 = vfmaq_f32(acc0, vfmaq_f32(m0, fa0, s0), vfmaq_f32(m0, fb0, s0));
            acc1 = vfmaq_f32(acc1, vfmaq_f32(m1, fa1, s1), vfmaq_f32(m1, fb1, s1));
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let va =
                *mins.get_unchecked(i) + (*ca.get_unchecked(i) as f32) * *scales.get_unchecked(i);
            let vb =
                *mins.get_unchecked(i) + (*cb.get_unchecked(i) as f32) * *scales.get_unchecked(i);
            sum += va * vb;
            i += 1;
        }
        sum
    }
}

#[inline]
fn l2_sq_sq8_pair(scales: &[f32], ca: &[u8], cb: &[u8]) -> f32 {
    #[cfg(target_arch = "aarch64")]
    {
        if scales.len() >= 8 && ca.len() == scales.len() && cb.len() == scales.len() {
            // SAFETY: NEON is baseline on `aarch64`, and all three slices share `scales.len()`.
            return unsafe { l2_sq_sq8_pair_neon(scales, ca, cb) };
        }
    }
    let mut sq = 0.0f32;
    for d in 0..scales.len() {
        let diff = (ca[d] as f32 - cb[d] as f32) * scales[d];
        sq += diff * diff;
    }
    sq
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_sq8_pair_neon(scales: &[f32], ca: &[u8], cb: &[u8]) -> f32 {
    use std::arch::aarch64::*;
    let len = scales.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `scales`, `ca`, and `cb` all have length `len`; loop guards keep
    // all SIMD loads and scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let a16 = vmovl_u8(vld1_u8(ca.as_ptr().add(i)));
            let b16 = vmovl_u8(vld1_u8(cb.as_ptr().add(i)));
            let fa0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(a16)));
            let fa1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(a16)));
            let fb0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(b16)));
            let fb1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(b16)));
            let s0 = vld1q_f32(scales.as_ptr().add(i));
            let s1 = vld1q_f32(scales.as_ptr().add(i + 4));
            let d0 = vmulq_f32(vsubq_f32(fa0, fb0), s0);
            let d1 = vmulq_f32(vsubq_f32(fa1, fb1), s1);
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let diff = (*ca.get_unchecked(i) as f32 - *cb.get_unchecked(i) as f32)
                * *scales.get_unchecked(i);
            sum += diff * diff;
            i += 1;
        }
        sum
    }
}

#[inline]
pub fn l2_sq_f32(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    {
        if a.len() >= 8 && a.len() == b.len() {
            // SAFETY: NEON is baseline on `aarch64`, and `a.len() == b.len()`.
            return unsafe { l2_sq_f32_neon(a, b) };
        }
    }
    let mut sum = 0.0f32;
    for i in 0..a.len() {
        let d = a[i] - b[i];
        sum += d * d;
    }
    sum
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_f32_neon(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let d0 = vsubq_f32(vld1q_f32(a.as_ptr().add(i)), vld1q_f32(b.as_ptr().add(i)));
            let d1 = vsubq_f32(
                vld1q_f32(a.as_ptr().add(i + 4)),
                vld1q_f32(b.as_ptr().add(i + 4)),
            );
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let d = *a.get_unchecked(i) - *b.get_unchecked(i);
            sum += d * d;
            i += 1;
        }
        sum
    }
}

/**
 * Exact SIMD `f32` distance for rescoring raw `Float32` slabs without per-dim closures.
 * Matches `coordinator_types::vector_distance(..., use_f32 = true)`.
 */
#[inline]
pub fn exact_f32_distance_simd(
    metric: VectorMetric,
    raw_bytes: &[u8],
    query: &[f32],
    query_norm_sq: f32,
) -> f64 {
    let dims = query.len();
    #[cfg(target_endian = "little")]
    let vec_slice: &[f32] = if raw_bytes.len() == dims * 4
        && (raw_bytes.as_ptr() as usize).is_multiple_of(std::mem::align_of::<f32>())
    {
        // SAFETY: `raw_bytes` is `f32`-aligned with exact byte length `dims * 4`, little-endian,
        // and every 4-byte pattern is a valid `f32`.
        unsafe { std::slice::from_raw_parts(raw_bytes.as_ptr().cast::<f32>(), dims) }
    } else {
        return exact_f32_distance_unaligned(metric, raw_bytes, query, query_norm_sq);
    };
    #[cfg(not(target_endian = "little"))]
    return exact_f32_distance_unaligned(metric, raw_bytes, query, query_norm_sq);

    #[cfg(target_endian = "little")]
    match metric {
        VectorMetric::CosineDistance => {
            let dot = dot_f32(vec_slice, query) as f64;
            let norm_a = dot_f32(vec_slice, vec_slice) as f64;
            let denom = (norm_a * (query_norm_sq as f64)).sqrt();
            if denom == 0.0 {
                f64::NAN
            } else {
                1.0 - (dot / denom)
            }
        }
        VectorMetric::DotProduct => dot_f32(vec_slice, query) as f64,
        VectorMetric::L2Distance => (l2_sq_f32(vec_slice, query) as f64).sqrt(),
    }
}

/**
 * Exact SIMD `f64`-accumulated distance between a raw `Float32` disk slab and an `f64`
 * query vector (the common SQL path where `vec` is `Array(Float32)` and the query literal
 * `[0.1, ...]` is `Array(Float64)`).
 */
#[inline]
pub fn exact_f32_vs_f64_distance_simd(
    metric: VectorMetric,
    raw_bytes: &[u8],
    query: &[f64],
    query_norm_sq: f64,
) -> f64 {
    let dims = query.len();
    #[cfg(target_endian = "little")]
    if raw_bytes.len() == dims * 4
        && (raw_bytes.as_ptr() as usize).is_multiple_of(std::mem::align_of::<f32>())
    {
        // SAFETY: `raw_bytes` is `f32`-aligned with exact byte length `dims * 4`, little-endian,
        // and every 4-byte pattern is a valid `f32`.
        let vec_slice =
            unsafe { std::slice::from_raw_parts(raw_bytes.as_ptr().cast::<f32>(), dims) };
        #[cfg(target_arch = "aarch64")]
        {
            if dims >= 4 {
                // SAFETY: NEON is baseline on `aarch64`, and `vec_slice.len() == query.len() == dims`.
                return unsafe { exact_f32_vs_f64_neon(metric, vec_slice, query, query_norm_sq) };
            }
        }
        let mut dot = 0.0f64;
        let mut na = 0.0f64;
        let mut l2 = 0.0f64;
        for i in 0..dims {
            let x = vec_slice[i] as f64;
            let y = query[i];
            match metric {
                VectorMetric::CosineDistance => {
                    dot += x * y;
                    na += x * x;
                }
                VectorMetric::DotProduct => dot += x * y,
                VectorMetric::L2Distance => {
                    let d = x - y;
                    l2 += d * d;
                }
            }
        }
        return match metric {
            VectorMetric::CosineDistance => {
                let denom = (na * query_norm_sq).sqrt();
                if denom == 0.0 {
                    f64::NAN
                } else {
                    1.0 - (dot / denom)
                }
            }
            VectorMetric::DotProduct => dot,
            VectorMetric::L2Distance => l2.sqrt(),
        };
    }
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut l2 = 0.0f64;
    for (i, chunk) in raw_bytes.as_chunks::<4>().0.iter().take(dims).enumerate() {
        let x = f32::from_le_bytes(*chunk) as f64;
        let y = query[i];
        match metric {
            VectorMetric::CosineDistance => {
                dot += x * y;
                na += x * x;
            }
            VectorMetric::DotProduct => dot += x * y,
            VectorMetric::L2Distance => {
                let d = x - y;
                l2 += d * d;
            }
        }
    }
    match metric {
        VectorMetric::CosineDistance => {
            let denom = (na * query_norm_sq).sqrt();
            if denom == 0.0 {
                f64::NAN
            } else {
                1.0 - (dot / denom)
            }
        }
        VectorMetric::DotProduct => dot,
        VectorMetric::L2Distance => l2.sqrt(),
    }
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn exact_f32_vs_f64_neon(
    metric: VectorMetric,
    a: &[f32],
    b: &[f64],
    query_norm_sq: f64,
) -> f64 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; every `i + 4 <= len` loop loads 4
    // elements from `a` and two 2-element vectors from `b`, and tail loops check `i < len`.
    unsafe {
        match metric {
            VectorMetric::CosineDistance => {
                let mut dot0 = vdupq_n_f64(0.0);
                let mut dot1 = vdupq_n_f64(0.0);
                let mut na0 = vdupq_n_f64(0.0);
                let mut na1 = vdupq_n_f64(0.0);
                while i + 4 <= len {
                    let f4 = vld1q_f32(a.as_ptr().add(i));
                    let x0 = vcvt_f64_f32(vget_low_f32(f4));
                    let x1 = vcvt_f64_f32(vget_high_f32(f4));
                    let y0 = vld1q_f64(b.as_ptr().add(i));
                    let y1 = vld1q_f64(b.as_ptr().add(i + 2));
                    dot0 = vfmaq_f64(dot0, x0, y0);
                    dot1 = vfmaq_f64(dot1, x1, y1);
                    na0 = vfmaq_f64(na0, x0, x0);
                    na1 = vfmaq_f64(na1, x1, x1);
                    i += 4;
                }
                let mut dot = vaddvq_f64(vaddq_f64(dot0, dot1));
                let mut na = vaddvq_f64(vaddq_f64(na0, na1));
                while i < len {
                    let x = *a.get_unchecked(i) as f64;
                    let y = *b.get_unchecked(i);
                    dot += x * y;
                    na += x * x;
                    i += 1;
                }
                let denom = (na * query_norm_sq).sqrt();
                if denom == 0.0 {
                    f64::NAN
                } else {
                    1.0 - (dot / denom)
                }
            }
            VectorMetric::DotProduct => {
                let mut dot0 = vdupq_n_f64(0.0);
                let mut dot1 = vdupq_n_f64(0.0);
                while i + 4 <= len {
                    let f4 = vld1q_f32(a.as_ptr().add(i));
                    let x0 = vcvt_f64_f32(vget_low_f32(f4));
                    let x1 = vcvt_f64_f32(vget_high_f32(f4));
                    dot0 = vfmaq_f64(dot0, x0, vld1q_f64(b.as_ptr().add(i)));
                    dot1 = vfmaq_f64(dot1, x1, vld1q_f64(b.as_ptr().add(i + 2)));
                    i += 4;
                }
                let mut dot = vaddvq_f64(vaddq_f64(dot0, dot1));
                while i < len {
                    dot += (*a.get_unchecked(i) as f64) * *b.get_unchecked(i);
                    i += 1;
                }
                dot
            }
            VectorMetric::L2Distance => {
                let mut s0 = vdupq_n_f64(0.0);
                let mut s1 = vdupq_n_f64(0.0);
                while i + 4 <= len {
                    let f4 = vld1q_f32(a.as_ptr().add(i));
                    let d0 =
                        vsubq_f64(vcvt_f64_f32(vget_low_f32(f4)), vld1q_f64(b.as_ptr().add(i)));
                    let d1 = vsubq_f64(
                        vcvt_f64_f32(vget_high_f32(f4)),
                        vld1q_f64(b.as_ptr().add(i + 2)),
                    );
                    s0 = vfmaq_f64(s0, d0, d0);
                    s1 = vfmaq_f64(s1, d1, d1);
                    i += 4;
                }
                let mut sum = vaddvq_f64(vaddq_f64(s0, s1));
                while i < len {
                    let d = (*a.get_unchecked(i) as f64) - *b.get_unchecked(i);
                    sum += d * d;
                    i += 1;
                }
                sum.sqrt()
            }
        }
    }
}

fn exact_f32_distance_unaligned(
    metric: VectorMetric,
    raw_bytes: &[u8],
    query: &[f32],
    query_norm_sq: f32,
) -> f64 {
    let mut dot = 0.0f32;
    let mut na = 0.0f32;
    let mut l2 = 0.0f32;
    for (i, chunk) in raw_bytes
        .as_chunks::<4>()
        .0
        .iter()
        .take(query.len())
        .enumerate()
    {
        let x = f32::from_le_bytes(*chunk);
        let y = query[i];
        match metric {
            VectorMetric::CosineDistance => {
                dot += x * y;
                na += x * x;
            }
            VectorMetric::DotProduct => dot += x * y,
            VectorMetric::L2Distance => {
                let d = x - y;
                l2 += d * d;
            }
        }
    }
    match metric {
        VectorMetric::CosineDistance => {
            let denom = ((na as f64) * (query_norm_sq as f64)).sqrt();
            if denom == 0.0 {
                f64::NAN
            } else {
                1.0 - (dot as f64 / denom)
            }
        }
        VectorMetric::DotProduct => dot as f64,
        VectorMetric::L2Distance => (l2 as f64).sqrt(),
    }
}

#[inline]
fn l2_sq_f32_sq8(shifted_q: &[f32], scales: &[f32], code: &[u8]) -> f32 {
    debug_assert_eq!(shifted_q.len(), scales.len());
    debug_assert_eq!(shifted_q.len(), code.len());
    #[cfg(target_arch = "aarch64")]
    {
        if shifted_q.len() >= 8 && scales.len() == shifted_q.len() && code.len() == shifted_q.len()
        {
            // SAFETY: NEON is baseline on `aarch64`, and all three slices share `shifted_q.len()`.
            return unsafe { l2_sq_f32_sq8_neon(shifted_q, scales, code) };
        }
    }
    let mut sum = 0.0f32;
    for i in 0..shifted_q.len() {
        let d = shifted_q[i] - (code[i] as f32) * scales[i];
        sum += d * d;
    }
    sum
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_f32_sq8_neon(shifted_q: &[f32], scales: &[f32], code: &[u8]) -> f32 {
    use std::arch::aarch64::*;
    let len = shifted_q.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `shifted_q`, `scales`, and `code` all have length `len`; loop
    // guards keep every SIMD load and scalar tail index inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        let mut acc2 = vdupq_n_f32(0.0);
        let mut acc3 = vdupq_n_f32(0.0);
        while i + 16 <= len {
            let c16 = vld1q_u8(code.as_ptr().add(i));
            let lo16 = vmovl_u8(vget_low_u8(c16));
            let hi16 = vmovl_u8(vget_high_u8(c16));
            let f0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(lo16)));
            let f1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(lo16)));
            let f2 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(hi16)));
            let f3 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(hi16)));
            let d0 = vfmsq_f32(
                vld1q_f32(shifted_q.as_ptr().add(i)),
                vld1q_f32(scales.as_ptr().add(i)),
                f0,
            );
            let d1 = vfmsq_f32(
                vld1q_f32(shifted_q.as_ptr().add(i + 4)),
                vld1q_f32(scales.as_ptr().add(i + 4)),
                f1,
            );
            let d2 = vfmsq_f32(
                vld1q_f32(shifted_q.as_ptr().add(i + 8)),
                vld1q_f32(scales.as_ptr().add(i + 8)),
                f2,
            );
            let d3 = vfmsq_f32(
                vld1q_f32(shifted_q.as_ptr().add(i + 12)),
                vld1q_f32(scales.as_ptr().add(i + 12)),
                f3,
            );
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            acc2 = vfmaq_f32(acc2, d2, d2);
            acc3 = vfmaq_f32(acc3, d3, d3);
            i += 16;
        }
        acc0 = vaddq_f32(acc0, acc2);
        acc1 = vaddq_f32(acc1, acc3);
        while i + 8 <= len {
            let c16 = vmovl_u8(vld1_u8(code.as_ptr().add(i)));
            let f0 = vcvtq_f32_u32(vmovl_u16(vget_low_u16(c16)));
            let f1 = vcvtq_f32_u32(vmovl_u16(vget_high_u16(c16)));
            let d0 = vfmsq_f32(
                vld1q_f32(shifted_q.as_ptr().add(i)),
                vld1q_f32(scales.as_ptr().add(i)),
                f0,
            );
            let d1 = vfmsq_f32(
                vld1q_f32(shifted_q.as_ptr().add(i + 4)),
                vld1q_f32(scales.as_ptr().add(i + 4)),
                f1,
            );
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let d = *shifted_q.get_unchecked(i)
                - (*code.get_unchecked(i) as f32) * *scales.get_unchecked(i);
            sum += d * d;
            i += 1;
        }
        sum
    }
}

/** Validated offsets and element counts derived from a `vquant.bin` header before allocation. */
struct ValidatedQuantizedLayout {
    /** Total per-row payload elements (`count * dims`, or `count * wpv` for BQ). */
    elem_count: usize,
    /** Byte offset of the `zero_norm` table from the start of the file. */
    zero_norm_off: u64,
}

/**
 * Validate `vquant.bin` header dimensions and exact file length using checked arithmetic
 * before allocating any heap buffers.
 *
 * # Errors
 *
 * Returns `FORMAT_ERROR` on arithmetic overflow, mismatched BQ `words_per_vec`, or any
 * mismatch between the header-declared size and `file_len`.
 */
fn validate_quantized_layout(
    kind: u8,
    dims: usize,
    count: usize,
    wpv: Option<usize>,
    file_len: u64,
) -> Result<ValidatedQuantizedLayout> {
    let overflow = || Error::format("VectorStore quantized header size overflow");
    let dims_u64 = dims as u64;
    let count_u64 = count as u64;
    let (elem_count_u64, zero_norm_off) = match kind {
        1 => {
            let meta = dims_u64.checked_mul(8).ok_or_else(overflow)?;
            let codes_off = 14u64.checked_add(meta).ok_or_else(overflow)?;
            let codes_len = count_u64.checked_mul(dims_u64).ok_or_else(overflow)?;
            let zero_norm_off = codes_off.checked_add(codes_len).ok_or_else(overflow)?;
            (codes_len, zero_norm_off)
        }
        2 => {
            let wpv = wpv.ok_or_else(|| Error::format("missing VectorStore BQ words_per_vec"))?;
            if wpv != dims.div_ceil(64) {
                return Err(Error::format(
                    "invalid VectorStore BQ words_per_vec for vector dimensions",
                ));
            }
            let wpv_u64 = wpv as u64;
            let meta = dims_u64.checked_mul(4).ok_or_else(overflow)?;
            let bits_off = 18u64.checked_add(meta).ok_or_else(overflow)?;
            let elem_count = count_u64.checked_mul(wpv_u64).ok_or_else(overflow)?;
            let bits_bytes = elem_count.checked_mul(8).ok_or_else(overflow)?;
            let zero_norm_off = bits_off.checked_add(bits_bytes).ok_or_else(overflow)?;
            (elem_count, zero_norm_off)
        }
        3 => {
            let elem_count = count_u64.checked_mul(dims_u64).ok_or_else(overflow)?;
            let data_bytes = elem_count.checked_mul(4).ok_or_else(overflow)?;
            let zero_norm_off = 14u64.checked_add(data_bytes).ok_or_else(overflow)?;
            (elem_count, zero_norm_off)
        }
        4 | 5 => {
            let elem_count = count_u64.checked_mul(dims_u64).ok_or_else(overflow)?;
            let data_bytes = elem_count.checked_mul(2).ok_or_else(overflow)?;
            let zero_norm_off = 14u64.checked_add(data_bytes).ok_or_else(overflow)?;
            (elem_count, zero_norm_off)
        }
        _ => return Err(Error::format("invalid quantized storage tag")),
    };
    let expected = zero_norm_off
        .checked_add(count_u64)
        .and_then(|v| v.checked_add(4))
        .ok_or_else(overflow)?;
    if file_len != expected {
        return Err(Error::format(
            "VectorStore quantized file length does not match header",
        ));
    }
    let elem_count = usize::try_from(elem_count_u64).map_err(|_| overflow())?;
    Ok(ValidatedQuantizedLayout {
        elem_count,
        zero_norm_off,
    })
}

#[inline]
fn l2_norm_sq_f64(a: &[f32]) -> f64 {
    let mut sum = 0.0f64;
    for &x in a {
        let v = f64::from(x);
        sum += v * v;
    }
    sum
}

fn metric_tag(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::CosineDistance => 1,
        VectorMetric::L2Distance => 2,
        VectorMetric::DotProduct => 3,
    }
}

fn metric_from_tag(tag: u8) -> Result<VectorMetric> {
    match tag {
        1 => Ok(VectorMetric::CosineDistance),
        2 => Ok(VectorMetric::L2Distance),
        3 => Ok(VectorMetric::DotProduct),
        _ => Err(Error::format("invalid VectorMetric tag")),
    }
}

fn read_bytes_direct(
    file: &dyn coordinator_files::StoreFile,
    off: &mut u64,
    len: usize,
    crc: &mut u32,
) -> Result<Vec<u8>> {
    let mut out = vec![0u8; len];
    if len > 0 {
        file.read_exact_at(&mut out, *off)?;
        *off += len as u64;
        *crc = crc32c::crc32c_append(*crc, &out);
    }
    Ok(out)
}

fn read_f32_direct(
    file: &dyn coordinator_files::StoreFile,
    off: &mut u64,
    count: usize,
    crc: &mut u32,
) -> Result<Vec<f32>> {
    let byte_len = count
        .checked_mul(4)
        .ok_or_else(|| Error::format("overflow reading quantized f32 vector"))?;
    let mut out = vec![0.0f32; count];
    if count > 0 {
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `out` holds `count` initialized `f32`s (`byte_len == count * 4`), `u8` has
            // alignment 1, and every bit pattern is valid for `f32`.
            let slice =
                unsafe { std::slice::from_raw_parts_mut(out.as_mut_ptr().cast::<u8>(), byte_len) };
            file.read_exact_at(slice, *off)?;
            *off += byte_len as u64;
            *crc = crc32c::crc32c_append(*crc, slice);
            return Ok(out);
        }
        #[cfg(not(target_endian = "little"))]
        {
            let raw = read_bytes_direct(file, off, byte_len, crc)?;
            for (dst, c) in out.iter_mut().zip(raw.as_chunks::<4>().0) {
                *dst = f32::from_le_bytes(*c);
            }
        }
    }
    Ok(out)
}

fn read_u16_direct(
    file: &dyn coordinator_files::StoreFile,
    off: &mut u64,
    count: usize,
    crc: &mut u32,
) -> Result<Vec<u16>> {
    let byte_len = count
        .checked_mul(2)
        .ok_or_else(|| Error::format("overflow reading quantized u16 vector"))?;
    let mut out = vec![0u16; count];
    if count > 0 {
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `out` holds `count` initialized `u16`s (`byte_len == count * 2`), `u8` has
            // alignment 1, and every bit pattern is valid for `u16`.
            let slice =
                unsafe { std::slice::from_raw_parts_mut(out.as_mut_ptr().cast::<u8>(), byte_len) };
            file.read_exact_at(slice, *off)?;
            *off += byte_len as u64;
            *crc = crc32c::crc32c_append(*crc, slice);
            return Ok(out);
        }
        #[cfg(not(target_endian = "little"))]
        {
            let raw = read_bytes_direct(file, off, byte_len, crc)?;
            for (dst, c) in out.iter_mut().zip(raw.as_chunks::<2>().0) {
                *dst = u16::from_le_bytes(*c);
            }
        }
    }
    Ok(out)
}

fn read_u64_direct(
    file: &dyn coordinator_files::StoreFile,
    off: &mut u64,
    count: usize,
    crc: &mut u32,
) -> Result<Vec<u64>> {
    let byte_len = count
        .checked_mul(8)
        .ok_or_else(|| Error::format("overflow reading quantized u64 vector"))?;
    let mut out = vec![0u64; count];
    if count > 0 {
        #[cfg(target_endian = "little")]
        {
            // SAFETY: `out` holds `count` initialized `u64`s (`byte_len == count * 8`), `u8` has
            // alignment 1, and every bit pattern is valid for `u64`.
            let slice =
                unsafe { std::slice::from_raw_parts_mut(out.as_mut_ptr().cast::<u8>(), byte_len) };
            file.read_exact_at(slice, *off)?;
            *off += byte_len as u64;
            *crc = crc32c::crc32c_append(*crc, slice);
            return Ok(out);
        }
        #[cfg(not(target_endian = "little"))]
        {
            let raw = read_bytes_direct(file, off, byte_len, crc)?;
            for (dst, c) in out.iter_mut().zip(raw.as_chunks::<8>().0) {
                *dst = u64::from_le_bytes(*c);
            }
        }
    }
    Ok(out)
}

#[allow(dead_code)]
fn read_bytes<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::format("overflow decoding quantized vectors"))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::format("unexpected EOF decoding quantized vectors"))?;
    *pos = end;
    Ok(s)
}

fn read_f32_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<f32>> {
    let byte_len = count
        .checked_mul(4)
        .ok_or_else(|| Error::format("overflow decoding quantized f32 vector"))?;
    let raw = read_bytes(buf, pos, byte_len)?;
    let mut out = vec![0.0f32; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw.len() == count * 4 == out.len() * size_of::<f32>()`, buffers do not
        // overlap (`out` is freshly allocated), and every bit pattern is valid for `f32`.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<4>().0) {
        *dst = f32::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_u16_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u16>> {
    let byte_len = count
        .checked_mul(2)
        .ok_or_else(|| Error::format("overflow decoding quantized u16 vector"))?;
    let raw = read_bytes(buf, pos, byte_len)?;
    let mut out = vec![0u16; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw.len() == count * 2 == out.len() * size_of::<u16>()`, buffers do not
        // overlap (`out` is freshly allocated), and every bit pattern is valid for `u16`.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<2>().0) {
        *dst = u16::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_u64_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u64>> {
    let byte_len = count
        .checked_mul(8)
        .ok_or_else(|| Error::format("overflow decoding quantized u64 vector"))?;
    let raw = read_bytes(buf, pos, byte_len)?;
    let mut out = vec![0u64; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw.len() == count * 8 == out.len() * size_of::<u64>()`, buffers do not
        // overlap (`out` is freshly allocated), and every bit pattern is valid for `u64`.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<8>().0) {
        *dst = u64::from_le_bytes(*c);
    }
    Ok(out)
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn f16x8_to_f32x4x2(
    src: std::arch::aarch64::uint16x8_t,
) -> (
    std::arch::aarch64::float32x4_t,
    std::arch::aarch64::float32x4_t,
) {
    use std::arch::aarch64::float32x4_t;
    let lo: float32x4_t;
    let hi: float32x4_t;
    // SAFETY: `fcvtl`/`fcvtl2` (f16 -> f32 widening) are baseline AdvSIMD instructions on
    // `aarch64` with pure register-to-register semantics and no memory or stack effects.
    unsafe {
        std::arch::asm!(
            "fcvtl {lo:v}.4s, {src:v}.4h",
            "fcvtl2 {hi:v}.4s, {src:v}.8h",
            src = in(vreg) src,
            lo = out(vreg) lo,
            hi = lateout(vreg) hi,
            options(pure, nomem, nostack),
        );
    }
    (lo, hi)
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
unsafe fn bf16x8_to_f32x4x2(
    src: std::arch::aarch64::uint16x8_t,
) -> (
    std::arch::aarch64::float32x4_t,
    std::arch::aarch64::float32x4_t,
) {
    use std::arch::aarch64::*;
    // SAFETY: Pure register NEON intrinsics are baseline on `aarch64`.
    unsafe {
        let lo = vreinterpretq_f32_u32(vshlq_n_u32::<16>(vmovl_u16(vget_low_u16(src))));
        let hi = vreinterpretq_f32_u32(vshlq_n_u32::<16>(vmovl_u16(vget_high_u16(src))));
        (lo, hi)
    }
}

#[inline]
fn dot_f32_f16(q: &[f32], v: &[u16]) -> f32 {
    debug_assert_eq!(q.len(), v.len());
    #[cfg(target_arch = "aarch64")]
    if q.len() >= 8 && q.len() == v.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `q.len() == v.len()`.
        return unsafe { dot_f32_f16_neon(q, v) };
    }
    let mut acc = 0.0f32;
    for i in 0..q.len() {
        acc += q[i] * (f16_to_f64(v[i]) as f32);
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_f32_f16_neon(q: &[f32], v: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = q.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `q.len() == v.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        let mut acc2 = vdupq_n_f32(0.0);
        let mut acc3 = vdupq_n_f32(0.0);
        while i + 16 <= len {
            let (f0, f1) = f16x8_to_f32x4x2(vld1q_u16(v.as_ptr().add(i)));
            let (f2, f3) = f16x8_to_f32x4x2(vld1q_u16(v.as_ptr().add(i + 8)));
            acc0 = vfmaq_f32(acc0, vld1q_f32(q.as_ptr().add(i)), f0);
            acc1 = vfmaq_f32(acc1, vld1q_f32(q.as_ptr().add(i + 4)), f1);
            acc2 = vfmaq_f32(acc2, vld1q_f32(q.as_ptr().add(i + 8)), f2);
            acc3 = vfmaq_f32(acc3, vld1q_f32(q.as_ptr().add(i + 12)), f3);
            i += 16;
        }
        acc0 = vaddq_f32(acc0, acc2);
        acc1 = vaddq_f32(acc1, acc3);
        while i + 8 <= len {
            let (f0, f1) = f16x8_to_f32x4x2(vld1q_u16(v.as_ptr().add(i)));
            acc0 = vfmaq_f32(acc0, vld1q_f32(q.as_ptr().add(i)), f0);
            acc1 = vfmaq_f32(acc1, vld1q_f32(q.as_ptr().add(i + 4)), f1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            sum += *q.get_unchecked(i) * (f16_to_f64(*v.get_unchecked(i)) as f32);
            i += 1;
        }
        sum
    }
}

#[inline]
fn l2_sq_f32_f16(q: &[f32], v: &[u16]) -> f32 {
    debug_assert_eq!(q.len(), v.len());
    #[cfg(target_arch = "aarch64")]
    if q.len() >= 8 && q.len() == v.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `q.len() == v.len()`.
        return unsafe { l2_sq_f32_f16_neon(q, v) };
    }
    let mut acc = 0.0f32;
    for i in 0..q.len() {
        let d = q[i] - (f16_to_f64(v[i]) as f32);
        acc += d * d;
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_f32_f16_neon(q: &[f32], v: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = q.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `q.len() == v.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (f0, f1) = f16x8_to_f32x4x2(vld1q_u16(v.as_ptr().add(i)));
            let d0 = vsubq_f32(vld1q_f32(q.as_ptr().add(i)), f0);
            let d1 = vsubq_f32(vld1q_f32(q.as_ptr().add(i + 4)), f1);
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let d = *q.get_unchecked(i) - (f16_to_f64(*v.get_unchecked(i)) as f32);
            sum += d * d;
            i += 1;
        }
        sum
    }
}

#[inline]
fn dot_f16_pair(a: &[u16], b: &[u16]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    if a.len() >= 8 && a.len() == b.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `a.len() == b.len()`.
        return unsafe { dot_f16_pair_neon(a, b) };
    }
    let mut acc = 0.0f32;
    for i in 0..a.len() {
        acc += (f16_to_f64(a[i]) as f32) * (f16_to_f64(b[i]) as f32);
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_f16_pair_neon(a: &[u16], b: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (a0, a1) = f16x8_to_f32x4x2(vld1q_u16(a.as_ptr().add(i)));
            let (b0, b1) = f16x8_to_f32x4x2(vld1q_u16(b.as_ptr().add(i)));
            acc0 = vfmaq_f32(acc0, a0, b0);
            acc1 = vfmaq_f32(acc1, a1, b1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            sum +=
                (f16_to_f64(*a.get_unchecked(i)) as f32) * (f16_to_f64(*b.get_unchecked(i)) as f32);
            i += 1;
        }
        sum
    }
}

#[inline]
fn l2_sq_f16_pair(a: &[u16], b: &[u16]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    if a.len() >= 8 && a.len() == b.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `a.len() == b.len()`.
        return unsafe { l2_sq_f16_pair_neon(a, b) };
    }
    let mut acc = 0.0f32;
    for i in 0..a.len() {
        let d = (f16_to_f64(a[i]) as f32) - (f16_to_f64(b[i]) as f32);
        acc += d * d;
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_f16_pair_neon(a: &[u16], b: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (a0, a1) = f16x8_to_f32x4x2(vld1q_u16(a.as_ptr().add(i)));
            let (b0, b1) = f16x8_to_f32x4x2(vld1q_u16(b.as_ptr().add(i)));
            let d0 = vsubq_f32(a0, b0);
            let d1 = vsubq_f32(a1, b1);
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let d =
                (f16_to_f64(*a.get_unchecked(i)) as f32) - (f16_to_f64(*b.get_unchecked(i)) as f32);
            sum += d * d;
            i += 1;
        }
        sum
    }
}

#[inline]
fn dot_f32_bf16(q: &[f32], v: &[u16]) -> f32 {
    debug_assert_eq!(q.len(), v.len());
    #[cfg(target_arch = "aarch64")]
    if q.len() >= 8 && q.len() == v.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `q.len() == v.len()`.
        return unsafe { dot_f32_bf16_neon(q, v) };
    }
    let mut acc = 0.0f32;
    for i in 0..q.len() {
        acc += q[i] * bf16_to_f32(v[i]);
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_f32_bf16_neon(q: &[f32], v: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = q.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `q.len() == v.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (f0, f1) = bf16x8_to_f32x4x2(vld1q_u16(v.as_ptr().add(i)));
            acc0 = vfmaq_f32(acc0, vld1q_f32(q.as_ptr().add(i)), f0);
            acc1 = vfmaq_f32(acc1, vld1q_f32(q.as_ptr().add(i + 4)), f1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            sum += *q.get_unchecked(i) * bf16_to_f32(*v.get_unchecked(i));
            i += 1;
        }
        sum
    }
}

#[inline]
fn l2_sq_f32_bf16(q: &[f32], v: &[u16]) -> f32 {
    debug_assert_eq!(q.len(), v.len());
    #[cfg(target_arch = "aarch64")]
    if q.len() >= 8 && q.len() == v.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `q.len() == v.len()`.
        return unsafe { l2_sq_f32_bf16_neon(q, v) };
    }
    let mut acc = 0.0f32;
    for i in 0..q.len() {
        let d = q[i] - bf16_to_f32(v[i]);
        acc += d * d;
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_f32_bf16_neon(q: &[f32], v: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = q.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `q.len() == v.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (f0, f1) = bf16x8_to_f32x4x2(vld1q_u16(v.as_ptr().add(i)));
            let d0 = vsubq_f32(vld1q_f32(q.as_ptr().add(i)), f0);
            let d1 = vsubq_f32(vld1q_f32(q.as_ptr().add(i + 4)), f1);
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let d = *q.get_unchecked(i) - bf16_to_f32(*v.get_unchecked(i));
            sum += d * d;
            i += 1;
        }
        sum
    }
}

#[inline]
fn dot_bf16_pair(a: &[u16], b: &[u16]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    if a.len() >= 8 && a.len() == b.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `a.len() == b.len()`.
        return unsafe { dot_bf16_pair_neon(a, b) };
    }
    let mut acc = 0.0f32;
    for i in 0..a.len() {
        acc += bf16_to_f32(a[i]) * bf16_to_f32(b[i]);
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn dot_bf16_pair_neon(a: &[u16], b: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (a0, a1) = bf16x8_to_f32x4x2(vld1q_u16(a.as_ptr().add(i)));
            let (b0, b1) = bf16x8_to_f32x4x2(vld1q_u16(b.as_ptr().add(i)));
            acc0 = vfmaq_f32(acc0, a0, b0);
            acc1 = vfmaq_f32(acc1, a1, b1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            sum += bf16_to_f32(*a.get_unchecked(i)) * bf16_to_f32(*b.get_unchecked(i));
            i += 1;
        }
        sum
    }
}

#[inline]
fn l2_sq_bf16_pair(a: &[u16], b: &[u16]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    if a.len() >= 8 && a.len() == b.len() {
        // SAFETY: NEON is baseline on `aarch64`, and `a.len() == b.len()`.
        return unsafe { l2_sq_bf16_pair_neon(a, b) };
    }
    let mut acc = 0.0f32;
    for i in 0..a.len() {
        let d = bf16_to_f32(a[i]) - bf16_to_f32(b[i]);
        acc += d * d;
    }
    acc
}

#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn l2_sq_bf16_pair_neon(a: &[u16], b: &[u16]) -> f32 {
    use std::arch::aarch64::*;
    let len = a.len();
    let mut i = 0usize;
    // SAFETY: Caller guarantees `a.len() == b.len() == len`; loop guards keep all SIMD loads and
    // scalar tail accesses inside `0..len`.
    unsafe {
        let mut acc0 = vdupq_n_f32(0.0);
        let mut acc1 = vdupq_n_f32(0.0);
        while i + 8 <= len {
            let (a0, a1) = bf16x8_to_f32x4x2(vld1q_u16(a.as_ptr().add(i)));
            let (b0, b1) = bf16x8_to_f32x4x2(vld1q_u16(b.as_ptr().add(i)));
            let d0 = vsubq_f32(a0, b0);
            let d1 = vsubq_f32(a1, b1);
            acc0 = vfmaq_f32(acc0, d0, d0);
            acc1 = vfmaq_f32(acc1, d1, d1);
            i += 8;
        }
        let mut sum = vaddvq_f32(vaddq_f32(acc0, acc1));
        while i < len {
            let d = bf16_to_f32(*a.get_unchecked(i)) - bf16_to_f32(*b.get_unchecked(i));
            sum += d * d;
            i += 1;
        }
        sum
    }
}

#[cfg(test)]
mod f16_bf16_simd_tests {
    use super::*;

    #[test]
    fn f16_and_bf16_simd_matches_scalar_reference() {
        let dims = 131; // non-multiple of 16 to cover main + tail loops
        let q: Vec<f32> = (0..dims).map(|i| ((i as f32) * 0.13).sin()).collect();
        let a_f32: Vec<f32> = (0..dims).map(|i| ((i as f32) * 0.27 + 0.5).cos()).collect();
        let b_f32: Vec<f32> = (0..dims).map(|i| ((i as f32) * 0.41 - 0.3).sin()).collect();

        let a_f16: Vec<u16> = a_f32.iter().map(|&x| f16_from_f64(x as f64)).collect();
        let b_f16: Vec<u16> = b_f32.iter().map(|&x| f16_from_f64(x as f64)).collect();
        let a_bf16: Vec<u16> = a_f32.iter().map(|&x| bf16_from_f64(x as f64)).collect();
        let b_bf16: Vec<u16> = b_f32.iter().map(|&x| bf16_from_f64(x as f64)).collect();

        let ref_dot_f16: f32 = q
            .iter()
            .zip(&a_f16)
            .map(|(&x, &h)| x * (f16_to_f64(h) as f32))
            .sum();
        let ref_l2_f16: f32 = q
            .iter()
            .zip(&a_f16)
            .map(|(&x, &h)| {
                let d = x - (f16_to_f64(h) as f32);
                d * d
            })
            .sum();
        let ref_pair_dot_f16: f32 = a_f16
            .iter()
            .zip(&b_f16)
            .map(|(&x, &y)| (f16_to_f64(x) as f32) * (f16_to_f64(y) as f32))
            .sum();
        let ref_pair_l2_f16: f32 = a_f16
            .iter()
            .zip(&b_f16)
            .map(|(&x, &y)| {
                let d = (f16_to_f64(x) as f32) - (f16_to_f64(y) as f32);
                d * d
            })
            .sum();

        assert!((dot_f32_f16(&q, &a_f16) - ref_dot_f16).abs() < 1e-4);
        assert!((l2_sq_f32_f16(&q, &a_f16) - ref_l2_f16).abs() < 1e-4);
        assert!((dot_f16_pair(&a_f16, &b_f16) - ref_pair_dot_f16).abs() < 1e-4);
        assert!((l2_sq_f16_pair(&a_f16, &b_f16) - ref_pair_l2_f16).abs() < 1e-4);

        let ref_dot_bf16: f32 = q
            .iter()
            .zip(&a_bf16)
            .map(|(&x, &h)| x * bf16_to_f32(h))
            .sum();
        let ref_l2_bf16: f32 = q
            .iter()
            .zip(&a_bf16)
            .map(|(&x, &h)| {
                let d = x - bf16_to_f32(h);
                d * d
            })
            .sum();
        let ref_pair_dot_bf16: f32 = a_bf16
            .iter()
            .zip(&b_bf16)
            .map(|(&x, &y)| bf16_to_f32(x) * bf16_to_f32(y))
            .sum();
        let ref_pair_l2_bf16: f32 = a_bf16
            .iter()
            .zip(&b_bf16)
            .map(|(&x, &y)| {
                let d = bf16_to_f32(x) - bf16_to_f32(y);
                d * d
            })
            .sum();

        assert!((dot_f32_bf16(&q, &a_bf16) - ref_dot_bf16).abs() < 1e-4);
        assert!((l2_sq_f32_bf16(&q, &a_bf16) - ref_l2_bf16).abs() < 1e-4);
        assert!((dot_bf16_pair(&a_bf16, &b_bf16) - ref_pair_dot_bf16).abs() < 1e-4);
        assert!((l2_sq_bf16_pair(&a_bf16, &b_bf16) - ref_pair_l2_bf16).abs() < 1e-4);
    }

    #[test]
    fn cosine_normalization_handles_huge_and_tiny_finite_vectors() {
        let huge = [1.0e20f32, 0.0, 0.0, 1.0e20];
        let tiny = [1.0e-25f32, 0.0, 0.0, 1.0e-25];
        for raw in [&huge[..], &tiny[..]] {
            for quant in [VectorQuantization::F32, VectorQuantization::I8] {
                let qv =
                    QuantizedVectors::build_from_f32(VectorMetric::CosineDistance, quant, 2, raw);
                let pq = qv.prepare_query(&raw[..2]);
                let d0 = qv.approx_order_distance(&pq, 0);
                let d1 = qv.approx_order_distance(&pq, 1);
                assert!(
                    d0.is_finite() && d0.abs() < 0.02,
                    "same direction dist={d0}"
                );
                assert!(
                    d1.is_finite() && (d1 - 1.0).abs() < 0.02,
                    "orthogonal dist={d1}"
                );
            }
        }
    }

    #[test]
    fn sq8_handles_tiny_subnormal_span_without_nan_codes() {
        let raw = [0.0f32, 0.0, 5.0e-41, 1.0e-40, 1.0e-40, 2.0e-40];
        let qv = QuantizedVectors::build_from_f32(
            VectorMetric::L2Distance,
            VectorQuantization::I8,
            2,
            &raw,
        );
        let QuantizedStorage::Sq8 { codes, .. } = &qv.storage else {
            panic!("expected Sq8 storage");
        };
        assert_eq!(codes, &[0, 0, 128, 127, 255, 255]);
    }

    #[test]
    fn decode_rejects_corrupt_header_counts_bad_bq_wpv_and_trailing_bytes() {
        // Oversized header dims/count with valid CRC must fail cleanly with FormatError, not OOM/panic.
        let mut payload = Vec::new();
        payload.extend_from_slice(QMAGIC);
        payload.push(metric_tag(VectorMetric::L2Distance));
        payload.extend_from_slice(&1_000_000u32.to_le_bytes()); // dims
        payload.extend_from_slice(&1_000_000u32.to_le_bytes()); // count
        payload.push(1); // Sq8
        let mut frame = payload.clone();
        frame.extend_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
        let err = QuantizedVectors::decode(&frame).unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::FormatError);

        // BQ with mismatched words_per_vec (0 instead of 1 for dims=4) must fail cleanly.
        let mut bq_payload = Vec::new();
        bq_payload.extend_from_slice(QMAGIC);
        bq_payload.push(metric_tag(VectorMetric::CosineDistance));
        bq_payload.extend_from_slice(&4u32.to_le_bytes()); // dims = 4
        bq_payload.extend_from_slice(&1u32.to_le_bytes()); // count = 1
        bq_payload.push(2); // Bq
        bq_payload.extend_from_slice(&0u32.to_le_bytes()); // corrupt wpv = 0
        for _ in 0..4 {
            bq_payload.extend_from_slice(&0.0f32.to_le_bytes());
        }
        bq_payload.push(0); // zero_norm
        let mut bq_frame = bq_payload.clone();
        bq_frame.extend_from_slice(&crc32c::crc32c(&bq_payload).to_le_bytes());
        let err = QuantizedVectors::decode(&bq_frame).unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::FormatError);

        // Trailing garbage before CRC trailer must be rejected.
        let valid = QuantizedVectors::build_from_f32(
            VectorMetric::L2Distance,
            VectorQuantization::F32,
            2,
            &[1.0, 2.0],
        )
        .encode();
        let mut with_tail = valid[..valid.len() - 4].to_vec();
        with_tail.push(0xAA);
        let crc = crc32c::crc32c(&with_tail);
        with_tail.extend_from_slice(&crc.to_le_bytes());
        let err = QuantizedVectors::decode(&with_tail).unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::FormatError);
    }
}
