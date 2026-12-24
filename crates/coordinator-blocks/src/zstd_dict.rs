/*!
 * ZSTD dictionary training, prepared thread-safe dictionaries for caching, and
 * dictionary-compressed block encoding/decoding (`Method::ZstdDict = 0x97`).
 */

use std::sync::Arc;

use coordinator_types::{Error, ErrorCode, Result};

use crate::{Method, cannot_decompress, framing::write_frame, read_block_with_dict};

/** Minimum trained dictionary size in bytes. */
pub const MIN_DICT_BYTES: usize = 256;

/** Maximum allowed dictionary size in bytes (256 KiB). */
pub const MAX_DICT_BYTES: usize = 262_144;

/** Maximum total sample bytes copied into the dictionary trainer (4 MiB). */
const MAX_TRAINING_BUDGET: usize = 4 * 1024 * 1024;

/** Minimum number of non-empty samples required to train a dictionary. */
const MIN_TRAINING_SAMPLES: usize = 8;

/** Minimum total sample bytes required to train a dictionary. */
const MIN_TRAINING_BYTES: usize = 512;

/**
 * Prepared ZSTD dictionary wrapper that is `Send + Sync + Clone` and ready for caching
 * in a shared part cache.
 *
 * Readers construct decode-only instances via [`CompiledZstdDict::for_decode`] to avoid
 * paying encoder-dictionary memory overhead; writers construct full instances via
 * [`CompiledZstdDict::new`].
 */
#[derive(Clone)]
pub struct CompiledZstdDict {
    decoder: Arc<zstd::dict::DecoderDictionary<'static>>,
    encoder: Option<(i32, Arc<zstd::dict::EncoderDictionary<'static>>)>,
    raw_bytes_len: usize,
}

impl std::fmt::Debug for CompiledZstdDict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledZstdDict")
            .field("raw_bytes_len", &self.raw_bytes_len)
            .field("has_encoder", &self.encoder.is_some())
            .field("encoder_level", &self.encoder.as_ref().map(|(l, _)| *l))
            .finish()
    }
}

// Compile-time check that CompiledZstdDict is Send + Sync + Clone for PartCache storage.
const _: fn() = || {
    fn assert_traits<T: Send + Sync + Clone>() {}
    assert_traits::<CompiledZstdDict>();
};

impl CompiledZstdDict {
    /**
     * Prepare a dictionary for both encoding at `level` and decoding.
     *
     * # Errors
     *
     * `INVALID_DEFINITION` if `dict_bytes` is empty or exceeds [`MAX_DICT_BYTES`].
     */
    pub fn new(dict_bytes: &[u8], level: i32) -> Result<Self> {
        validate_dict_bytes(dict_bytes)?;
        let decoder = Arc::new(zstd::dict::DecoderDictionary::copy(dict_bytes));
        let encoder = Arc::new(zstd::dict::EncoderDictionary::copy(dict_bytes, level));
        Ok(Self {
            decoder,
            encoder: Some((level, encoder)),
            raw_bytes_len: dict_bytes.len(),
        })
    }

    /**
     * Prepare a decode-only dictionary for readers and shared caches.
     *
     * # Errors
     *
     * `CANNOT_DECOMPRESS` if `dict_bytes` is empty or exceeds [`MAX_DICT_BYTES`].
     */
    pub fn for_decode(dict_bytes: &[u8]) -> Result<Self> {
        if dict_bytes.is_empty() || dict_bytes.len() > MAX_DICT_BYTES {
            return Err(cannot_decompress(format!(
                "invalid ZSTD dictionary size {} (expected 1..={MAX_DICT_BYTES})",
                dict_bytes.len()
            )));
        }
        let decoder = Arc::new(zstd::dict::DecoderDictionary::copy(dict_bytes));
        Ok(Self {
            decoder,
            encoder: None,
            raw_bytes_len: dict_bytes.len(),
        })
    }

    /** Return the raw serialized dictionary size in bytes. */
    pub fn raw_bytes_len(&self) -> usize {
        self.raw_bytes_len
    }

    /** Return an approximate resident memory footprint in bytes for cache accounting. */
    pub fn estimated_bytes(&self) -> usize {
        let multiplier = if self.encoder.is_some() { 6 } else { 3 };
        self.raw_bytes_len.saturating_mul(multiplier) + 4096
    }

    /** Return the prepared compression level, if an encoder dictionary was compiled. */
    pub fn level(&self) -> Option<i32> {
        self.encoder.as_ref().map(|(level, _)| *level)
    }

    /** Access the prepared `DecoderDictionary`. */
    pub fn decoder(&self) -> &zstd::dict::DecoderDictionary<'static> {
        &self.decoder
    }

    /** Access the prepared `EncoderDictionary`, if present. */
    pub fn encoder(&self) -> Option<&zstd::dict::EncoderDictionary<'static>> {
        self.encoder.as_ref().map(|(_, enc)| enc.as_ref())
    }

    /**
     * Compress `data` using the prepared encoder dictionary.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` if this dictionary was prepared for decoding only or ZSTD fails.
     */
    pub fn compress(&self, data: &[u8]) -> Result<Vec<u8>> {
        let Some((_, encoder)) = &self.encoder else {
            return Err(Error::internal(
                "ZSTD dictionary was prepared for decoding only",
            ));
        };
        let mut compressor = zstd::bulk::Compressor::with_prepared_dictionary(encoder)
            .map_err(|err| Error::internal(format!("cannot create ZSTD dict compressor: {err}")))?;
        compressor
            .compress(data)
            .map_err(|err| Error::internal(format!("cannot compress with ZSTD dictionary: {err}")))
    }

    /**
     * Decompress `compressed` using the prepared decoder dictionary and verify its exact
     * decompressed length matches `expected_size`.
     *
     * # Errors
     *
     * `CANNOT_DECOMPRESS` if decompression fails or produces a different byte length.
     */
    pub fn decompress(&self, compressed: &[u8], expected_size: usize) -> Result<Vec<u8>> {
        let mut decompressor = zstd::bulk::Decompressor::with_prepared_dictionary(&self.decoder)
            .map_err(cannot_decompress)?;
        let decoded = decompressor
            .decompress(compressed, expected_size)
            .map_err(cannot_decompress)?;
        if decoded.len() != expected_size {
            return Err(cannot_decompress(format!(
                "{} bytes decompressed with ZSTD dictionary, {expected_size} recorded",
                decoded.len()
            )));
        }
        Ok(decoded)
    }
}

fn validate_dict_bytes(dict_bytes: &[u8]) -> Result<()> {
    if dict_bytes.is_empty() || dict_bytes.len() > MAX_DICT_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "ZSTD dictionary size must be in 1..={MAX_DICT_BYTES} bytes, got {}",
                dict_bytes.len()
            ),
        ));
    }
    Ok(())
}

/**
 * Train a ZSTD dictionary from `samples` using a bounded training budget.
 *
 * Samples are copied into a contiguous buffer (strided evenly when total sample bytes
 * exceed the 4 MiB training cap) and passed to `zstd::dict::from_continuous`.
 *
 * # Arguments
 *
 * * `samples` - Individual sample byte slices (e.g., blocks or rows).
 * * `max_dict_bytes` - Target upper bound on dictionary size; clamped to
 *   `MIN_DICT_BYTES..=MAX_DICT_BYTES`.
 *
 * # Errors
 *
 * `INVALID_DEFINITION` if `max_dict_bytes == 0`, there are too few non-empty samples or
 * bytes to train, or the ZSTD trainer rejects the sample set.
 */
pub fn train_zstd_dict(samples: &[&[u8]], max_dict_bytes: usize) -> Result<Vec<u8>> {
    if max_dict_bytes == 0 {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "ZSTD dictionary max size must be greater than zero",
        ));
    }
    let non_empty: Vec<&[u8]> = samples.iter().copied().filter(|s| !s.is_empty()).collect();
    if non_empty.len() < MIN_TRAINING_SAMPLES {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "at least {MIN_TRAINING_SAMPLES} non-empty samples are required to train a ZSTD dictionary, got {}",
                non_empty.len()
            ),
        ));
    }

    let total_raw: usize = non_empty.iter().map(|s| s.len()).sum();
    if total_raw < MIN_TRAINING_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!(
                "at least {MIN_TRAINING_BYTES} sample bytes are required to train a ZSTD dictionary, got {total_raw}"
            ),
        ));
    }

    let mut continuous = Vec::with_capacity(total_raw.min(MAX_TRAINING_BUDGET));
    let mut sizes = Vec::with_capacity(non_empty.len());

    if total_raw <= MAX_TRAINING_BUDGET {
        for sample in &non_empty {
            continuous.extend_from_slice(sample);
            sizes.push(sample.len());
        }
    } else {
        // Bound both the sampled slice count and per-sample bytes so we always collect at
        // least `MIN_TRAINING_SAMPLES` slices distributed across the full input within budget.
        const MAX_SAMPLED_SLICES: usize = 256;
        let stride = (non_empty.len() / MAX_SAMPLED_SLICES).max(1);
        let sampled_count = non_empty.len().div_ceil(stride);
        let per_sample_cap = (MAX_TRAINING_BUDGET / sampled_count.max(1)).max(256);
        let mut idx = 0usize;
        while idx < non_empty.len() && continuous.len() < MAX_TRAINING_BUDGET {
            let remaining = MAX_TRAINING_BUDGET - continuous.len();
            let sample = non_empty[idx];
            let take = sample.len().min(per_sample_cap).min(remaining);
            if take > 0 {
                continuous.extend_from_slice(&sample[..take]);
                sizes.push(take);
            }
            idx += stride;
        }
    }

    if sizes.len() < MIN_TRAINING_SAMPLES || continuous.len() < MIN_TRAINING_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "insufficient sample data within training budget to train a ZSTD dictionary",
        ));
    }

    let target_size = max_dict_bytes.clamp(MIN_DICT_BYTES, MAX_DICT_BYTES);
    let dict = zstd::dict::from_continuous(&continuous, &sizes, target_size).map_err(|err| {
        Error::new(
            ErrorCode::InvalidDefinition,
            format!("ZSTD dictionary training failed: {err}"),
        )
    })?;
    if dict.is_empty() || dict.len() > MAX_DICT_BYTES {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            format!("trained ZSTD dictionary has invalid length {}", dict.len()),
        ));
    }
    Ok(dict)
}

/**
 * Append a ZSTD dictionary-compressed block to `out`.
 *
 * Uses `dict`'s prepared encoder dictionary (note: the compression level is configured
 * when preparing `dict`; `_level` is accepted for API symmetry). Just like `Method::Zstd`,
 * if dictionary compression does not shrink `data`, the block is stored uncompressed as
 * `Method::None`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` if `data` exceeds 4 GiB, `dict` is decode-only, or compression fails.
 */
pub fn write_zstd_dict_block(
    dict: &CompiledZstdDict,
    _level: i32,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<()> {
    let _ = u32::try_from(data.len()).map_err(|_| {
        Error::internal(format!(
            "a block of {} bytes is longer than 4 GiB",
            data.len()
        ))
    })?;
    let compressed = dict.compress(data)?;
    if compressed.len() < data.len() {
        write_frame(Method::ZstdDict, data.len(), &compressed, out)
    } else {
        write_frame(Method::None, data.len(), data, out)
    }
}

/**
 * Convenience wrapper around [`read_block_with_dict`] for reading a block with a dictionary.
 *
 * # Returns
 *
 * Total byte length of the block read from `bytes`.
 *
 * # Errors
 *
 * Same error conditions as [`read_block_with_dict`].
 */
pub fn read_zstd_dict_block(
    bytes: &[u8],
    dict: &CompiledZstdDict,
    out: &mut Vec<u8>,
) -> Result<usize> {
    read_block_with_dict(bytes, Some(dict), out)
}
