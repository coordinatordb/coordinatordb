/*!
 * Construction of per-column [`ColumnPayloadIndex`] variants from materialized segment rows.
 */

use std::collections::BTreeMap;

use coordinator_types::{DataType, Row, Value};
use roaring::RoaringBitmap;

use super::helpers::{
    is_float_like, is_integer_like, is_signed_int, uuid_to_be_bytes, value_to_f64, value_to_i128,
};
use super::json_map::{
    encode_json_bool_key, encode_json_int_key, encode_json_str_key, encode_map_kv_key,
    encode_map_presence_key,
};
use super::{ColumnPayloadIndex, FLOAT_BINS, MAX_INVERTED_DISTINCT, hash_bytes64};

impl ColumnPayloadIndex {
    /** Build a payload index for column `col_idx` if its type is indexable. */
    pub fn build(ty: &DataType, rows: &[Row], col_idx: usize) -> Option<Self> {
        let inner = ty.remove_nullable().remove_low_cardinality();
        if let DataType::Json(def) = inner {
            if ty.is_nullable() {
                return None;
            }
            let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
            for (doc, row) in rows.iter().enumerate() {
                let doc_id = doc as u32;
                let Value::Json(obj) = &row[col_idx] else {
                    return None;
                };
                for (path, raw_val) in obj.paths.iter() {
                    if path.len() > 128 {
                        continue;
                    }
                    let (held_ty, inner_val): (&DataType, &Value) = match raw_val {
                        Value::Dynamic(boxed) => (&boxed.0, &boxed.1),
                        Value::Null => continue,
                        other => {
                            let Some((_, declared)) = def
                                .typed_paths
                                .binary_search_by(|(p, _)| p.as_ref().cmp(path.as_ref()))
                                .ok()
                                .map(|i| &def.typed_paths[i])
                            else {
                                continue;
                            };
                            (declared.remove_nullable(), other)
                        }
                    };
                    let key = match (held_ty, inner_val) {
                        (DataType::String, Value::String(s)) if s.len() <= 256 => {
                            encode_json_str_key(path.as_bytes(), s.as_ref())
                        }
                        // Bail out on >256B strings (matching Map and scalar String indexes) so
                        // `IS NULL`, `!=`, and `NOT IN` never silently drop or misclassify rows.
                        (DataType::String, Value::String(_)) => return None,
                        (DataType::Int64, Value::Int64(n)) => {
                            encode_json_int_key(path.as_bytes(), *n)
                        }
                        (DataType::Bool, v) => {
                            let Some(b) = value_to_i128(v) else {
                                continue;
                            };
                            encode_json_bool_key(path.as_bytes(), b != 0)
                        }
                        _ => continue,
                    };
                    if let Some(bm) = str_entries.get_mut(&key) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(key, bm);
                    } else {
                        return None;
                    }
                }
            }
            let mut keys = Vec::with_capacity(str_entries.len());
            let mut offsets = Vec::with_capacity(str_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in str_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            return Some(Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls: RoaringBitmap::new(),
            });
        }
        if let DataType::Map(def) = inner {
            if ty.is_nullable() || def.key.is_nullable() || def.value.is_nullable() {
                return None;
            }
            if !matches!(def.key.remove_low_cardinality(), DataType::String)
                || !matches!(def.value.remove_low_cardinality(), DataType::String)
            {
                return None;
            }
            let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
            let mut seen_keys: Vec<&[u8]> = Vec::new();
            for (doc, row) in rows.iter().enumerate() {
                let doc_id = doc as u32;
                let Value::Map(entries) = &row[col_idx] else {
                    return None;
                };
                seen_keys.clear();
                for (k_val, v_val) in entries.iter() {
                    let (Value::String(kb), Value::String(vb)) = (k_val, v_val) else {
                        return None;
                    };
                    let k = kb.as_ref();
                    let v = vb.as_ref();
                    if k.len() > 128 || v.len() > 256 {
                        return None;
                    }
                    // CoordinatorDB Map lookup returns the first matching key.
                    if seen_keys.contains(&k) {
                        continue;
                    }
                    seen_keys.push(k);
                    let presence_key = encode_map_presence_key(k);
                    if let Some(bm) = str_entries.get_mut(&presence_key) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(presence_key, bm);
                    } else {
                        return None;
                    }
                    let kv_key = encode_map_kv_key(k, v);
                    if let Some(bm) = str_entries.get_mut(&kv_key) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(kv_key, bm);
                    } else {
                        return None;
                    }
                }
            }
            let mut keys = Vec::with_capacity(str_entries.len());
            let mut offsets = Vec::with_capacity(str_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in str_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            return Some(Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls: RoaringBitmap::new(),
            });
        }
        if let DataType::Array(elem_ty) = inner {
            if ty.is_nullable() || elem_ty.is_nullable() {
                return None;
            }
            let elem_inner = elem_ty.remove_low_cardinality();
            let elem_is_int = is_integer_like(elem_inner);
            let elem_is_str = matches!(elem_inner, DataType::String);
            if !elem_is_int && !elem_is_str {
                return None;
            }
            if elem_is_int {
                let mut int_entries: BTreeMap<i128, RoaringBitmap> = BTreeMap::new();
                let mut len_entries: BTreeMap<u32, RoaringBitmap> = BTreeMap::new();
                for (doc, row) in rows.iter().enumerate() {
                    let doc_id = doc as u32;
                    let Value::Array(items) = &row[col_idx] else {
                        return None;
                    };
                    len_entries
                        .entry(items.len() as u32)
                        .or_default()
                        .insert(doc_id);
                    for item in items.iter() {
                        let n = value_to_i128(item)?;
                        if let Some(bm) = int_entries.get_mut(&n) {
                            bm.insert(doc_id);
                        } else if int_entries.len() < MAX_INVERTED_DISTINCT {
                            let mut bm = RoaringBitmap::new();
                            bm.insert(doc_id);
                            int_entries.insert(n, bm);
                        } else {
                            return None;
                        }
                    }
                }
                let mut keys = Vec::with_capacity(int_entries.len());
                let mut offsets = Vec::with_capacity(int_entries.len() + 1);
                let mut blobs = Vec::new();
                offsets.push(0);
                for (k, bm) in int_entries {
                    keys.push(k);
                    bm.serialize_into(&mut blobs).ok()?;
                    offsets.push(blobs.len() as u32);
                }
                let (len_keys, len_offsets, len_blobs) = pack_u32_bitmaps(len_entries)?;
                return Some(Self::InvertedArray {
                    elements: Box::new(Self::InvertedInt {
                        keys,
                        offsets,
                        blobs,
                        nulls: RoaringBitmap::new(),
                    }),
                    len_keys,
                    len_offsets,
                    len_blobs,
                    nulls: RoaringBitmap::new(),
                });
            } else {
                let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
                let mut len_entries: BTreeMap<u32, RoaringBitmap> = BTreeMap::new();
                for (doc, row) in rows.iter().enumerate() {
                    let doc_id = doc as u32;
                    let Value::Array(items) = &row[col_idx] else {
                        return None;
                    };
                    len_entries
                        .entry(items.len() as u32)
                        .or_default()
                        .insert(doc_id);
                    for item in items.iter() {
                        let Value::String(b) = item else {
                            return None;
                        };
                        if b.len() > 256 {
                            return None;
                        }
                        if let Some(bm) = str_entries.get_mut(b.as_ref()) {
                            bm.insert(doc_id);
                        } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                            let mut bm = RoaringBitmap::new();
                            bm.insert(doc_id);
                            str_entries.insert(b.to_vec(), bm);
                        } else {
                            return None;
                        }
                    }
                }
                let mut keys = Vec::with_capacity(str_entries.len());
                let mut offsets = Vec::with_capacity(str_entries.len() + 1);
                let mut blobs = Vec::new();
                offsets.push(0);
                for (k, bm) in str_entries {
                    keys.push(k);
                    bm.serialize_into(&mut blobs).ok()?;
                    offsets.push(blobs.len() as u32);
                }
                let (len_keys, len_offsets, len_blobs) = pack_u32_bitmaps(len_entries)?;
                return Some(Self::InvertedArray {
                    elements: Box::new(Self::InvertedBytes {
                        keys,
                        offsets,
                        blobs,
                        nulls: RoaringBitmap::new(),
                    }),
                    len_keys,
                    len_offsets,
                    len_blobs,
                    nulls: RoaringBitmap::new(),
                });
            }
        }
        let is_int = is_integer_like(inner);
        let is_float = is_float_like(inner);
        let is_str = matches!(inner, DataType::String);
        let is_uuid = matches!(inner, DataType::Uuid);
        if !is_int && !is_float && !is_str && !is_uuid {
            return None;
        }

        if is_float {
            let mut nulls = RoaringBitmap::new();
            let mut min_v = f64::INFINITY;
            let mut max_v = f64::NEG_INFINITY;
            let mut prev_v: Option<f64> = None;
            let mut sorted_asc = true;
            let mut vals: Vec<(u32, f64)> = Vec::with_capacity(rows.len());
            for (doc, row) in rows.iter().enumerate() {
                let doc_id = doc as u32;
                let val = &row[col_idx];
                if matches!(val, Value::Null) {
                    nulls.insert(doc_id);
                    sorted_asc = false;
                    continue;
                }
                let f = value_to_f64(val)?;
                if f.is_nan() {
                    return None;
                }
                if f < min_v {
                    min_v = f;
                }
                if f > max_v {
                    max_v = f;
                }
                if let Some(p) = prev_v
                    && f < p
                {
                    sorted_asc = false;
                }
                prev_v = Some(f);
                vals.push((doc_id, f));
            }
            if vals.is_empty() {
                min_v = 0.0;
                max_v = 0.0;
            } else if !min_v.is_finite() || !max_v.is_finite() {
                // Skip float payload indexing when any row holds +/-Infinity so range pruning
                // never collapses `[min, max]` to `[0.0, 0.0]`.
                return None;
            }
            let span = max_v - min_v;
            if !sorted_asc && vals.len() >= 256 && span > 0.0 && span.is_finite() {
                let mut b_mins = vec![f64::INFINITY; FLOAT_BINS];
                let mut b_maxs = vec![f64::NEG_INFINITY; FLOAT_BINS];
                let mut b_maps: Vec<RoaringBitmap> =
                    (0..FLOAT_BINS).map(|_| RoaringBitmap::new()).collect();
                let scale = (FLOAT_BINS as f64) / span;
                for (doc_id, f) in vals {
                    let b = (((f - min_v) * scale) as usize).min(FLOAT_BINS - 1);
                    if f < b_mins[b] {
                        b_mins[b] = f;
                    }
                    if f > b_maxs[b] {
                        b_maxs[b] = f;
                    }
                    b_maps[b].insert(doc_id);
                }
                let mut bucket_mins = Vec::with_capacity(FLOAT_BINS);
                let mut bucket_maxs = Vec::with_capacity(FLOAT_BINS);
                let mut offsets = Vec::with_capacity(FLOAT_BINS + 1);
                let mut blobs = Vec::new();
                offsets.push(0);
                for b in 0..FLOAT_BINS {
                    if b_maps[b].is_empty() {
                        continue;
                    }
                    bucket_mins.push(b_mins[b]);
                    bucket_maxs.push(b_maxs[b]);
                    b_maps[b].serialize_into(&mut blobs).ok()?;
                    offsets.push(blobs.len() as u32);
                }
                return Some(Self::BinnedFloat {
                    min: min_v,
                    max: max_v,
                    bucket_mins,
                    bucket_maxs,
                    offsets,
                    blobs,
                    nulls,
                });
            }
            return Some(Self::NumericMetaFloat {
                min: min_v,
                max: max_v,
                sorted_asc,
                nulls,
            });
        }

        let signed = is_signed_int(inner);
        let mut int_entries: BTreeMap<i128, RoaringBitmap> = BTreeMap::new();
        let mut str_entries: BTreeMap<Vec<u8>, RoaringBitmap> = BTreeMap::new();
        let mut nulls = RoaringBitmap::new();
        let mut overflowed = false;
        let mut str_overflowed = false;
        let mut min_v = i128::MAX;
        let mut max_v = i128::MIN;
        let mut prev_v: Option<i128> = None;
        let mut sorted_asc = true;

        for (doc, row) in rows.iter().enumerate() {
            let doc_id = doc as u32;
            let val = &row[col_idx];
            if matches!(val, Value::Null) {
                nulls.insert(doc_id);
                sorted_asc = false;
                continue;
            }
            if is_int {
                let n = value_to_i128(val)?;
                if n < min_v {
                    min_v = n;
                }
                if n > max_v {
                    max_v = n;
                }
                if let Some(p) = prev_v
                    && n < p
                {
                    sorted_asc = false;
                }
                prev_v = Some(n);
                if !overflowed {
                    if let Some(bm) = int_entries.get_mut(&n) {
                        bm.insert(doc_id);
                    } else if int_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        int_entries.insert(n, bm);
                    } else {
                        overflowed = true;
                        int_entries.clear();
                    }
                }
            } else {
                let uuid_buf;
                let bytes: &[u8] = if is_uuid {
                    uuid_buf = uuid_to_be_bytes(val)?;
                    &uuid_buf
                } else {
                    match val {
                        Value::String(b) => b.as_ref(),
                        _ => return None,
                    }
                };
                if bytes.len() > 256 || (str_overflowed && bytes.len() > 128) {
                    return None;
                }
                if !str_overflowed {
                    if let Some(bm) = str_entries.get_mut(bytes) {
                        bm.insert(doc_id);
                    } else if str_entries.len() < MAX_INVERTED_DISTINCT {
                        let mut bm = RoaringBitmap::new();
                        bm.insert(doc_id);
                        str_entries.insert(bytes.to_vec(), bm);
                    } else {
                        if bytes.len() > 128 {
                            return None;
                        }
                        str_overflowed = true;
                        str_entries.clear();
                    }
                }
            }
        }

        if is_int {
            let high_card_int = int_entries.len() > 256 && int_entries.len() * 4 >= rows.len();
            if overflowed || high_card_int {
                if min_v > max_v {
                    min_v = 0;
                    max_v = 0;
                }
                if !sorted_asc && min_v >= i128::from(i64::MIN) && max_v <= i128::from(i64::MAX) {
                    let mut pairs: Vec<(i64, u32)> = Vec::with_capacity(rows.len());
                    for (doc, row) in rows.iter().enumerate() {
                        if matches!(row[col_idx], Value::Null) {
                            continue;
                        }
                        if let Some(n) = value_to_i128(&row[col_idx]) {
                            pairs.push((n as i64, doc as u32));
                        }
                    }
                    pairs.sort_unstable();
                    let mut keys = Vec::with_capacity(pairs.len());
                    let mut docs = Vec::with_capacity(pairs.len());
                    for (k, d) in pairs {
                        keys.push(k);
                        docs.push(d);
                    }
                    return Some(Self::SortedInt {
                        signed,
                        min: min_v,
                        max: max_v,
                        keys,
                        docs,
                        nulls,
                    });
                }
                return Some(Self::NumericMeta {
                    signed,
                    min: min_v,
                    max: max_v,
                    sorted_asc,
                    nulls,
                });
            }
            let mut keys = Vec::with_capacity(int_entries.len());
            let mut offsets = Vec::with_capacity(int_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in int_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            Some(Self::InvertedInt {
                keys,
                offsets,
                blobs,
                nulls,
            })
        } else if str_overflowed {
            let mut pairs: Vec<(u64, u32)> = Vec::with_capacity(rows.len());
            for (doc, row) in rows.iter().enumerate() {
                if matches!(row[col_idx], Value::Null) {
                    continue;
                }
                let h = if is_uuid {
                    let b = uuid_to_be_bytes(&row[col_idx])?;
                    hash_bytes64(&b)
                } else {
                    let Value::String(b) = &row[col_idx] else {
                        return None;
                    };
                    if b.len() > 128 {
                        return None;
                    }
                    hash_bytes64(b.as_ref())
                };
                pairs.push((h, doc as u32));
            }
            pairs.sort_unstable();
            let mut hashes = Vec::with_capacity(pairs.len());
            let mut docs = Vec::with_capacity(pairs.len());
            for (h, d) in pairs {
                hashes.push(h);
                docs.push(d);
            }
            Some(Self::SortedHashBytes {
                hashes,
                docs,
                nulls,
            })
        } else {
            let mut keys = Vec::with_capacity(str_entries.len());
            let mut offsets = Vec::with_capacity(str_entries.len() + 1);
            let mut blobs = Vec::new();
            offsets.push(0);
            for (k, bm) in str_entries {
                keys.push(k);
                bm.serialize_into(&mut blobs).ok()?;
                offsets.push(blobs.len() as u32);
            }
            Some(Self::InvertedBytes {
                keys,
                offsets,
                blobs,
                nulls,
            })
        }
    }
}

fn pack_u32_bitmaps(
    entries: BTreeMap<u32, RoaringBitmap>,
) -> Option<(Vec<u32>, Vec<u32>, Vec<u8>)> {
    let mut keys = Vec::with_capacity(entries.len());
    let mut offsets = Vec::with_capacity(entries.len() + 1);
    let mut blobs = Vec::new();
    offsets.push(0);
    for (k, bm) in entries {
        keys.push(k);
        bm.serialize_into(&mut blobs).ok()?;
        offsets.push(blobs.len() as u32);
    }
    Some((keys, offsets, blobs))
}
