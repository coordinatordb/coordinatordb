/*!
 * On-disk `VSP\x02` (and legacy `VSP\x01`) serialization and deserialization for
 * [`ColumnPayloadIndex`] files (`pidx_<col_idx>.bin`) with CRC32C verification.
 */

use coordinator_files::FileStore;
use coordinator_types::{Error, ErrorCode, Result};
use roaring::RoaringBitmap;

use crate::codec::{read_all_file, write_all_file};

use super::ColumnPayloadIndex;

const PIDX_MAGIC_V1: &[u8; 4] = b"VSP\x01";
const PIDX_MAGIC_V2: &[u8; 4] = b"VSP\x02";

impl ColumnPayloadIndex {
    /** Persist to `seg_dir/pidx_<col_idx>.bin` using compact `VSP\x02` layout. */
    pub fn write_file(
        &self,
        files: &dyn FileStore,
        seg_dir: &str,
        col_idx: usize,
        sync: bool,
    ) -> Result<u64> {
        let mut out = Vec::new();
        out.extend_from_slice(PIDX_MAGIC_V2);
        self.write_body(&mut out)?;
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        let path = format!("{seg_dir}/pidx_{col_idx}.bin");
        write_all_file(files, &path, &out, sync)?;
        Ok(out.len() as u64)
    }

    fn write_body(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::InvertedInt {
                keys,
                offsets,
                blobs,
                nulls,
            } => {
                out.push(1);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
                for &k in keys {
                    out.extend_from_slice(&k.to_le_bytes());
                }
                for &o in offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(blobs);
            }
            Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            } => {
                out.push(4);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
                for k in keys {
                    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    out.extend_from_slice(k);
                }
                for &o in offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(blobs);
            }
            Self::NumericMeta {
                signed,
                min,
                max,
                sorted_asc,
                nulls,
            } => {
                out.push(2);
                out.push(u8::from(*signed));
                out.push(u8::from(*sorted_asc));
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                write_roaring(nulls, out)?;
            }
            Self::NumericMetaFloat {
                min,
                max,
                sorted_asc,
                nulls,
            } => {
                out.push(3);
                out.push(u8::from(*sorted_asc));
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                write_roaring(nulls, out)?;
            }
            Self::BinnedFloat {
                min,
                max,
                bucket_mins,
                bucket_maxs,
                offsets,
                blobs,
                nulls,
            } => {
                out.push(5);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                out.extend_from_slice(&(bucket_mins.len() as u32).to_le_bytes());
                out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
                for &v in bucket_mins {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                for &v in bucket_maxs {
                    out.extend_from_slice(&v.to_le_bytes());
                }
                for &o in offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(blobs);
            }
            Self::SortedInt {
                signed,
                min,
                max,
                keys,
                docs,
                nulls,
            } => {
                out.push(6);
                out.push(u8::from(*signed));
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
                out.reserve(keys.len() * 8 + docs.len() * 4);
                for &k in keys {
                    out.extend_from_slice(&k.to_le_bytes());
                }
                for &d in docs {
                    out.extend_from_slice(&d.to_le_bytes());
                }
            }
            Self::SortedHashBytes {
                hashes,
                docs,
                nulls,
            } => {
                out.push(7);
                write_roaring(nulls, out)?;
                out.extend_from_slice(&(hashes.len() as u32).to_le_bytes());
                out.reserve(hashes.len() * 8 + docs.len() * 4);
                for &h in hashes {
                    out.extend_from_slice(&h.to_le_bytes());
                }
                for &d in docs {
                    out.extend_from_slice(&d.to_le_bytes());
                }
            }
            Self::InvertedArray {
                elements,
                len_keys,
                len_offsets,
                len_blobs,
                nulls,
            } => {
                out.push(8);
                write_roaring(nulls, out)?;
                elements.write_body(out)?;
                out.extend_from_slice(&(len_keys.len() as u32).to_le_bytes());
                out.extend_from_slice(&(len_blobs.len() as u32).to_le_bytes());
                for &k in len_keys {
                    out.extend_from_slice(&k.to_le_bytes());
                }
                for &o in len_offsets {
                    out.extend_from_slice(&o.to_le_bytes());
                }
                out.extend_from_slice(len_blobs);
            }
        }
        Ok(())
    }

    /** Load from `seg_dir/pidx_<col_idx>.bin` (supports both `VSP\x02` and legacy `VSP\x01`). */
    pub fn read_file(files: &dyn FileStore, seg_dir: &str, col_idx: usize) -> Result<Self> {
        let bytes = read_all_file(files, &format!("{seg_dir}/pidx_{col_idx}.bin"))?;
        if bytes.len() < 9 {
            return Err(Error::format("truncated VectorStore payload index"));
        }
        let magic = &bytes[..4];
        if magic != PIDX_MAGIC_V2 && magic != PIDX_MAGIC_V1 {
            return Err(Error::format("invalid VectorStore payload index magic"));
        }
        let payload = &bytes[..bytes.len() - 4];
        let want_crc_bytes: [u8; 4] = bytes[bytes.len() - 4..]
            .try_into()
            .map_err(|_| Error::format("truncated VectorStore payload index trailer"))?;
        let want_crc = u32::from_le_bytes(want_crc_bytes);
        if crc32c::crc32c(payload) != want_crc {
            return Err(Error::new(
                ErrorCode::ChecksumDoesntMatch,
                "VectorStore payload index checksum mismatch",
            ));
        }
        let kind = payload[4];
        let mut pos = 5usize;
        if magic == PIDX_MAGIC_V1 {
            return read_v1(payload, kind, &mut pos);
        }
        Self::read_body(payload, kind, &mut pos)
    }

    fn read_body(payload: &[u8], kind: u8, pos: &mut usize) -> Result<Self> {
        match kind {
            1 => {
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let blob_len = read_u32(payload, pos)? as usize;
                let keys = read_i128_vec(payload, pos, count)?;
                let offsets = read_u32_vec(payload, pos, count + 1)?;
                let blobs = read_slice(payload, pos, blob_len)?.to_vec();
                Ok(Self::InvertedInt {
                    keys,
                    offsets,
                    blobs,
                    nulls,
                })
            }
            2 => {
                let signed = read_u8(payload, pos)? != 0;
                let sorted_asc = read_u8(payload, pos)? != 0;
                let min = read_i128(payload, pos)?;
                let max = read_i128(payload, pos)?;
                let nulls = read_roaring(payload, pos)?;
                Ok(Self::NumericMeta {
                    signed,
                    min,
                    max,
                    sorted_asc,
                    nulls,
                })
            }
            3 => {
                let sorted_asc = read_u8(payload, pos)? != 0;
                let min = read_f64(payload, pos)?;
                let max = read_f64(payload, pos)?;
                let nulls = read_roaring(payload, pos)?;
                Ok(Self::NumericMetaFloat {
                    min,
                    max,
                    sorted_asc,
                    nulls,
                })
            }
            4 => {
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let blob_len = read_u32(payload, pos)? as usize;
                let mut keys = Vec::with_capacity(count);
                for _ in 0..count {
                    let len = read_u32(payload, pos)? as usize;
                    keys.push(read_slice(payload, pos, len)?.to_vec());
                }
                let offsets = read_u32_vec(payload, pos, count + 1)?;
                let blobs = read_slice(payload, pos, blob_len)?.to_vec();
                Ok(Self::InvertedBytes {
                    keys,
                    offsets,
                    blobs,
                    nulls,
                })
            }
            5 => {
                let nulls = read_roaring(payload, pos)?;
                let min = read_f64(payload, pos)?;
                let max = read_f64(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let blob_len = read_u32(payload, pos)? as usize;
                let mut bucket_mins = Vec::with_capacity(count);
                for _ in 0..count {
                    bucket_mins.push(read_f64(payload, pos)?);
                }
                let mut bucket_maxs = Vec::with_capacity(count);
                for _ in 0..count {
                    bucket_maxs.push(read_f64(payload, pos)?);
                }
                let offsets = read_u32_vec(payload, pos, count + 1)?;
                let blobs = read_slice(payload, pos, blob_len)?.to_vec();
                Ok(Self::BinnedFloat {
                    min,
                    max,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                })
            }
            6 => {
                let signed = read_u8(payload, pos)? != 0;
                let min = read_i128(payload, pos)?;
                let max = read_i128(payload, pos)?;
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let keys = read_i64_vec(payload, pos, count)?;
                let docs = read_u32_vec(payload, pos, count)?;
                Ok(Self::SortedInt {
                    signed,
                    min,
                    max,
                    keys,
                    docs,
                    nulls,
                })
            }
            7 => {
                let nulls = read_roaring(payload, pos)?;
                let count = read_u32(payload, pos)? as usize;
                let hashes = read_u64_vec(payload, pos, count)?;
                let docs = read_u32_vec(payload, pos, count)?;
                Ok(Self::SortedHashBytes {
                    hashes,
                    docs,
                    nulls,
                })
            }
            8 => {
                let nulls = read_roaring(payload, pos)?;
                let elem_kind = read_u8(payload, pos)?;
                let elements = Box::new(Self::read_body(payload, elem_kind, pos)?);
                let len_count = read_u32(payload, pos)? as usize;
                let len_blob_len = read_u32(payload, pos)? as usize;
                let len_keys = read_u32_vec(payload, pos, len_count)?;
                let len_offsets = read_u32_vec(payload, pos, len_count + 1)?;
                let len_blobs = read_slice(payload, pos, len_blob_len)?.to_vec();
                Ok(Self::InvertedArray {
                    elements,
                    len_keys,
                    len_offsets,
                    len_blobs,
                    nulls,
                })
            }
            _ => Err(Error::format("invalid payload index kind")),
        }
    }
}

fn read_v1(payload: &[u8], kind: u8, pos: &mut usize) -> Result<ColumnPayloadIndex> {
    match kind {
        1 => {
            let nulls = read_roaring(payload, pos)?;
            let count = read_u32(payload, pos)? as usize;
            let mut int_keys = Vec::new();
            let mut str_keys = Vec::new();
            let mut offsets = Vec::with_capacity(count + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            let mut is_str = false;
            for i in 0..count {
                let ktag = read_u8(payload, pos)?;
                match ktag {
                    1 => int_keys.push(read_i128(payload, pos)?),
                    2 => {
                        if i == 0 {
                            is_str = true;
                        }
                        let len = read_u32(payload, pos)? as usize;
                        str_keys.push(read_slice(payload, pos, len)?.to_vec());
                    }
                    _ => return Err(Error::format("invalid payload index key tag")),
                }
                let bm_len = read_u32(payload, pos)? as usize;
                let bm_slice = read_slice(payload, pos, bm_len)?;
                blobs.extend_from_slice(bm_slice);
                offsets.push(blobs.len() as u32);
            }
            if is_str {
                Ok(ColumnPayloadIndex::InvertedBytes {
                    keys: str_keys,
                    offsets,
                    blobs,
                    nulls,
                })
            } else {
                Ok(ColumnPayloadIndex::InvertedInt {
                    keys: int_keys,
                    offsets,
                    blobs,
                    nulls,
                })
            }
        }
        2 => {
            let signed = read_u8(payload, pos)? != 0;
            let sorted_asc = read_u8(payload, pos)? != 0;
            let min = read_i128(payload, pos)?;
            let max = read_i128(payload, pos)?;
            let nulls = read_roaring(payload, pos)?;
            Ok(ColumnPayloadIndex::NumericMeta {
                signed,
                min,
                max,
                sorted_asc,
                nulls,
            })
        }
        _ => Err(Error::format("invalid payload index v1 kind")),
    }
}

fn write_roaring(bm: &RoaringBitmap, out: &mut Vec<u8>) -> Result<()> {
    let mut tmp = Vec::with_capacity(bm.serialized_size());
    bm.serialize_into(&mut tmp)
        .map_err(|e| Error::io(format!("failed to serialize roaring bitmap: {e}")))?;
    out.extend_from_slice(&(tmp.len() as u32).to_le_bytes());
    out.extend_from_slice(&tmp);
    Ok(())
}

fn read_roaring(buf: &[u8], pos: &mut usize) -> Result<RoaringBitmap> {
    let len = read_u32(buf, pos)? as usize;
    let slice = read_slice(buf, pos, len)?;
    RoaringBitmap::deserialize_from(slice)
        .map_err(|e| Error::format(format!("corrupt roaring bitmap in payload index: {e}")))
}

fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8> {
    let b = *buf
        .get(*pos)
        .ok_or_else(|| Error::format("unexpected EOF in payload index"))?;
    *pos += 1;
    Ok(b)
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let raw: [u8; 4] = read_slice(buf, pos, 4)?
        .try_into()
        .map_err(|_| Error::format("unexpected EOF in payload index"))?;
    Ok(u32::from_le_bytes(raw))
}

fn read_i128(buf: &[u8], pos: &mut usize) -> Result<i128> {
    let raw: [u8; 16] = read_slice(buf, pos, 16)?
        .try_into()
        .map_err(|_| Error::format("unexpected EOF in payload index"))?;
    Ok(i128::from_le_bytes(raw))
}

fn read_f64(buf: &[u8], pos: &mut usize) -> Result<f64> {
    let raw: [u8; 8] = read_slice(buf, pos, 8)?
        .try_into()
        .map_err(|_| Error::format("unexpected EOF in payload index"))?;
    Ok(f64::from_le_bytes(raw))
}

fn read_u32_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u32>> {
    let byte_len = count
        .checked_mul(4)
        .ok_or_else(|| Error::format("VectorStore payload index u32 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0u32; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw` and `out` are non-overlapping, `raw.len() == count * size_of::<T>()`, and primitive integers accept any bit pattern.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<4>().0) {
        *dst = u32::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_i128_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<i128>> {
    let byte_len = count
        .checked_mul(16)
        .ok_or_else(|| Error::format("VectorStore payload index i128 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0i128; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw` and `out` are non-overlapping, `raw.len() == count * size_of::<T>()`, and primitive integers accept any bit pattern.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<16>().0) {
        *dst = i128::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_i64_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<i64>> {
    let byte_len = count
        .checked_mul(8)
        .ok_or_else(|| Error::format("VectorStore payload index i64 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0i64; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw` and `out` are non-overlapping, `raw.len() == count * size_of::<T>()`, and primitive integers accept any bit pattern.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.as_ptr(), out.as_mut_ptr().cast::<u8>(), raw.len());
        }
        return Ok(out);
    }
    for (dst, c) in out.iter_mut().zip(raw.as_chunks::<8>().0) {
        *dst = i64::from_le_bytes(*c);
    }
    Ok(out)
}

fn read_u64_vec(buf: &[u8], pos: &mut usize, count: usize) -> Result<Vec<u64>> {
    let byte_len = count
        .checked_mul(8)
        .ok_or_else(|| Error::format("VectorStore payload index u64 vector size overflow"))?;
    let raw = read_slice(buf, pos, byte_len)?;
    let mut out = vec![0u64; count];
    #[cfg(target_endian = "little")]
    if count > 0 {
        // SAFETY: `raw` and `out` are non-overlapping, `raw.len() == count * size_of::<T>()`, and primitive integers accept any bit pattern.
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

fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::format("overflow in payload index"))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::format("unexpected EOF in payload index"))?;
    *pos = end;
    Ok(s)
}
