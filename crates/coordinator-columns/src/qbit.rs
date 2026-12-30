/*!
 * `QBit(T, N)` columns in bit planes. A vector of `N` elements of `T`
 * (`Int8`, `Float16`, `BFloat16`, `Float32`, `Float64`, of `B` bits) is stored as bit planes: plane
 * `j` holds bit `B - 1 - j` (the most significant first) of every element, one bit per
 * element, so a reader can read the high bits of every element alone. A vector stored in
 * strides of `S` elements (`S` = `N` when not strided) has `B` planes per stride, stride
 * after stride; a plane is a `FixedString(⌈S / 8⌉)`.
 *
 * Within a plane, element `i` of its stride is bit `i ^ 7` counted from the plane's last
 * bit (bit 7 of byte 0 is the first bit): elements 0..7 are the last byte, from its least
 * significant bit up, elements 8..15 the byte before it, and so on, as the engine orders them.
 *
 * The column is the tuple of the planes: plane after plane, each with one `FixedString`
 * per row.
 */

use coordinator_types::{
    DataType, Error, ErrorCode, QBitDef, Result, Value, bf16_from_f64, bf16_to_f32, f16_from_f64,
    f16_to_f64,
};

use crate::mismatch;

/** The layout of a `QBit`'s planes. */
pub(crate) struct Planes {
    /** Bits per element, the planes per stride. */
    pub bits: usize,
    /** Elements per stride. */
    pub stride: usize,
    /** Strides per vector. */
    pub strides: usize,
    /** Bytes of one plane of one row. */
    pub bytes: usize,
}

impl Planes {
    pub(crate) fn of(def: &QBitDef) -> Planes {
        let stride = def.stride.max(1) as usize;
        Planes {
            bits: def.element_bits() as usize,
            stride,
            strides: def.dimension as usize / stride,
            bytes: stride.div_ceil(8),
        }
    }

    /** The planes of a row. */
    pub(crate) fn count(&self) -> usize {
        self.bits * self.strides
    }

    /** The byte and the bit mask of element `i` of a stride within a plane. */
    fn position(&self, i: usize) -> (usize, u8) {
        let bit = self.bytes * 8 - 1 - (i ^ 7);
        (bit / 8, 1 << (bit % 8))
    }
}

/**
 * Reconstruct the leading `used_dims` coordinates of a `QBit` value at `precision` bits.
 * Below full precision an omitted suffix is represented by its midpoint, except that
 * floating-point values whose retained magnitude bits are all zero collapse to signed zero
 * so full-vector and partial bit-plane reconstruction agree bit-for-bit; one-bit precision
 * keeps only the coordinate's sign and produces `-1` or `1`.
 *
 * # Errors
 *
 * `INVALID_ARGUMENT` when the precision or dimension count is outside the type's domain,
 * and `SIZES_OF_ARRAYS_DONT_MATCH` when the value has another dimension.
 */
pub fn approximate_qbit(
    def: &QBitDef,
    value: &Value,
    precision: u32,
    used_dims: usize,
) -> Result<Value> {
    let bits = def.element_bits();
    if precision == 0 || precision > bits || used_dims == 0 || used_dims > def.dimension as usize {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "QBit precision and used dimensions are outside the type's domain",
        ));
    }
    let Value::Array(elements) = value else {
        return Err(Error::internal("QBit value is not an array"));
    };
    if elements.len() != def.dimension as usize {
        return Err(Error::new(
            ErrorCode::SizesOfArraysDontMatch,
            format!(
                "QBit vector has dimension {}, expected {}",
                elements.len(),
                def.dimension
            ),
        ));
    }
    let mut out = Vec::with_capacity(used_dims);
    for value in &elements[..used_dims] {
        let word = element_word(&def.element, value)
            .ok_or_else(|| Error::internal("QBit element does not match its type"))?;
        out.push(approximate_element(def, word, precision));
    }
    Ok(Value::Array(out.into_boxed_slice()))
}

fn approximate_element(def: &QBitDef, word: u64, precision: u32) -> Value {
    let bits = def.element_bits();
    if precision == 1 {
        let negative = word >> (bits - 1) & 1 == 1;
        return if def.element == DataType::Int8 {
            Value::Int64(if negative { -1 } else { 1 })
        } else {
            Value::Float64(if negative { -1.0 } else { 1.0 })
        };
    }
    let shift = bits - precision;
    // Partial bit-plane scans only read the leading `precision` bits and leave the lower
    // `shift` bits zero, so zero-collapse must inspect only the retained prefix bits.
    let prefix = (word >> shift) << shift;
    let floating_zero = def.element != DataType::Int8 && prefix & ((1u64 << (bits - 1)) - 1) == 0;
    let approximate = if shift == 0 || floating_zero {
        prefix
    } else {
        prefix | (1u64 << (shift - 1))
    };
    element_value(&def.element, approximate)
}

/** The bits of an element of a `QBit` of `element`, as an unsigned word in the low bits. */
fn element_word(element: &DataType, value: &Value) -> Option<u64> {
    Some(match (element, value) {
        (DataType::Int8, Value::Int64(v)) => u64::from(*v as i8 as u8),
        (DataType::Float16, Value::Float64(v)) => u64::from(f16_from_f64(*v)),
        (DataType::BFloat16, Value::Float64(v)) => u64::from(bf16_from_f64(*v)),
        (DataType::Float32, Value::Float64(v)) => u64::from((*v as f32).to_bits()),
        (DataType::Float64, Value::Float64(v)) => v.to_bits(),
        _ => return None,
    })
}

/** The element of a `QBit` of `element` whose bits are `word`. */
fn element_value(element: &DataType, word: u64) -> Value {
    match element {
        DataType::Int8 => Value::Int64(i64::from(word as u8 as i8)),
        DataType::Float16 => Value::Float64(f16_to_f64(word as u16)),
        DataType::BFloat16 => Value::Float64(f64::from(bf16_to_f32(word as u16))),
        DataType::Float32 => Value::Float64(f64::from(f32::from_bits(word as u32))),
        _ => Value::Float64(f64::from_bits(word)),
    }
}

/**
 * Write the planes of one vector to `out` (`planes.count() * planes.bytes` bytes, plane
 * after plane).
 *
 * # Returns
 *
 * `false` when `value` is not a vector of the type.
 */
pub(crate) fn transpose(def: &QBitDef, planes: &Planes, value: &Value, out: &mut [u8]) -> bool {
    let Value::Array(elements) = value else {
        return false;
    };
    if elements.len() != def.dimension as usize {
        return false;
    }
    out.fill(0);
    for (i, element) in elements.iter().enumerate() {
        let Some(word) = element_word(&def.element, element) else {
            return false;
        };
        let (stride, local) = (i / planes.stride, i % planes.stride);
        let (byte, mask) = planes.position(local);
        for plane in 0..planes.bits {
            if word >> (planes.bits - 1 - plane) & 1 == 1 {
                out[(stride * planes.bits + plane) * planes.bytes + byte] |= mask;
            }
        }
    }
    true
}

/** The vector whose planes are `planes_of(p)` for each plane `p`. */
pub(crate) fn untranspose<'b>(
    def: &QBitDef,
    planes: &Planes,
    planes_of: impl Fn(usize) -> &'b [u8],
) -> Value {
    let mut elements = Vec::with_capacity(def.dimension as usize);
    for i in 0..def.dimension as usize {
        let (stride, local) = (i / planes.stride, i % planes.stride);
        let (byte, mask) = planes.position(local);
        let mut word = 0u64;
        for plane in 0..planes.bits {
            if planes_of(stride * planes.bits + plane)[byte] & mask != 0 {
                word |= 1 << (planes.bits - 1 - plane);
            }
        }
        elements.push(element_value(&def.element, word));
    }
    Value::Array(elements.into())
}

/**
 * The planes of each of `values` (of `ty`, whose definition is `def`), row after row:
 * `planes.count() * planes.bytes` bytes per row, plane after plane.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not a vector of the type.
 */
pub(crate) fn transpose_rows(
    ty: &DataType,
    def: &QBitDef,
    planes: &Planes,
    values: &[&Value],
) -> Result<Vec<u8>> {
    let row = planes.count() * planes.bytes;
    let mut rows = vec![0u8; values.len() * row];
    for (&value, out) in values.iter().zip(rows.chunks_exact_mut(row.max(1))) {
        if !transpose(def, planes, value, out) {
            return Err(mismatch(ty, value));
        }
    }
    Ok(rows)
}

/** Plane `p` of each row of `rows`, as [`transpose_rows`] made them. */
pub(crate) fn plane<'a>(
    planes: &Planes,
    rows: &'a [u8],
    p: usize,
) -> impl Iterator<Item = &'a [u8]> {
    let (row, bytes) = (planes.count() * planes.bytes, planes.bytes);
    rows.chunks_exact(row.max(1))
        .map(move |r| &r[p * bytes..(p + 1) * bytes])
}

/**
 * Write the planes of `values` (of `ty`, whose definition is `def`) to `data`, plane after
 * plane, each with one `FixedString` per row.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not a vector of the type.
 */
pub(crate) fn write(
    ty: &DataType,
    def: &QBitDef,
    values: &[&Value],
    data: &mut Vec<u8>,
) -> Result<()> {
    let planes = Planes::of(def);
    let rows = transpose_rows(ty, def, &planes, values)?;
    for p in 0..planes.count() {
        plane(&planes, &rows, p).for_each(|bytes| data.extend_from_slice(bytes));
    }
    Ok(())
}

/**
 * Make `rows` vectors from their planes: `columns[p]` holds plane `p` of every row, row
 * after row (`rows * planes.bytes` bytes).
 */
pub(crate) fn untranspose_rows(
    def: &QBitDef,
    planes: &Planes,
    columns: &[&[u8]],
    rows: usize,
    out: &mut Vec<Value>,
) {
    for r in 0..rows {
        out.push(untranspose(def, planes, |p| {
            &columns[p][r * planes.bytes..(r + 1) * planes.bytes]
        }));
    }
}

/** Reconstruct vectors from only their selected leading planes and stride groups. */
pub(crate) fn untranspose_rows_approx(
    def: &QBitDef,
    planes: &Planes,
    columns: &[Option<&[u8]>],
    rows: usize,
    precision: u32,
    used_dims: usize,
    out: &mut Vec<Value>,
) {
    for row in 0..rows {
        let mut elements = Vec::with_capacity(used_dims);
        for i in 0..used_dims {
            let (stride, local) = (i / planes.stride, i % planes.stride);
            let (byte, mask) = planes.position(local);
            let mut word = 0u64;
            for plane in 0..precision as usize {
                let bytes =
                    columns[stride * planes.bits + plane].expect("a selected QBit plane has bytes");
                if bytes[row * planes.bytes + byte] & mask != 0 {
                    word |= 1 << (planes.bits - 1 - plane);
                }
            }
            elements.push(approximate_element(def, word, precision));
        }
        out.push(Value::Array(elements.into_boxed_slice()));
    }
}

/**
 * Read `rows` vectors from their planes.
 *
 * # Errors
 *
 * `eof` when the bytes end first.
 */
pub(crate) fn read(
    def: &QBitDef,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: coordinator_types::ErrorCode,
) -> Result<()> {
    let planes = Planes::of(def);
    let plane_bytes = rows
        .checked_mul(planes.bytes)
        .ok_or_else(|| crate::corrupt("too many rows"))?;
    let columns: Vec<&[u8]> = (0..planes.count())
        .map(|_| crate::take_with_eof(input, plane_bytes, eof))
        .collect::<Result<_>>()?;
    untranspose_rows(def, &planes, &columns, rows, out);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approximation_uses_the_truncation_interval_midpoint() {
        let DataType::QBit(def) = DataType::qbit(DataType::Float64, 2, None).unwrap() else {
            unreachable!()
        };
        let value = Value::Array(Box::new([Value::Float64(0.0), Value::Float64(1.0)]));
        let approximate = approximate_qbit(&def, &value, 16, 2).unwrap();
        assert_eq!(
            approximate.as_slice().unwrap(),
            &[Value::Float64(0.0), Value::Float64(1.03125)]
        );
        assert_eq!(approximate_qbit(&def, &value, 64, 2).unwrap(), value);
        let negative_zero = Value::Array(Box::new([Value::Float64(-0.0), Value::Float64(0.0)]));
        let Value::Array(approximate) = approximate_qbit(&def, &negative_zero, 16, 1).unwrap()
        else {
            unreachable!()
        };
        let Value::Float64(negative_zero) = &approximate[0] else {
            unreachable!()
        };
        assert_eq!(negative_zero.to_bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn one_bit_approximation_keeps_only_signs() {
        let DataType::QBit(def) = DataType::qbit(DataType::Float32, 2, None).unwrap() else {
            unreachable!()
        };
        let value = Value::Array(Box::new([Value::Float64(-2.0), Value::Float64(0.0)]));
        assert_eq!(
            approximate_qbit(&def, &value, 1, 2)
                .unwrap()
                .as_slice()
                .unwrap(),
            &[Value::Float64(-1.0), Value::Float64(1.0)]
        );
    }

    #[test]
    fn approximate_qbit_matches_partial_bit_plane_reconstruction() {
        let cases: &[(DataType, &[Value], &[u32])] = &[
            (
                DataType::Float16,
                &[
                    Value::Float64(0.0),
                    Value::Float64(-0.0),
                    Value::Float64(0.5),
                    Value::Float64(-1.0),
                    Value::Float64(0.00390625),
                    Value::Float64(4.0),
                ],
                &[1, 2, 3, 4, 8, 16],
            ),
            (
                DataType::BFloat16,
                &[
                    Value::Float64(0.0),
                    Value::Float64(-0.0),
                    Value::Float64(1.0),
                    Value::Float64(-0.5),
                    Value::Float64(1e-30),
                    Value::Float64(3.5),
                ],
                &[1, 2, 4, 8, 16],
            ),
            (
                DataType::Float32,
                &[
                    Value::Float64(0.0),
                    Value::Float64(-0.0),
                    Value::Float64(0.5),
                    Value::Float64(1.0),
                    Value::Float64(-1.0),
                    Value::Float64(1e-30),
                ],
                &[1, 2, 4, 9, 16, 32],
            ),
            (
                DataType::Float64,
                &[
                    Value::Float64(0.0),
                    Value::Float64(-0.0),
                    Value::Float64(0.5),
                    Value::Float64(-1.0),
                    Value::Float64(1e-200),
                    Value::Float64(2.5),
                ],
                &[1, 2, 4, 12, 16, 64],
            ),
            (
                DataType::Int8,
                &[
                    Value::Int64(-128),
                    Value::Int64(-1),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(63),
                    Value::Int64(127),
                ],
                &[1, 2, 4, 8],
            ),
        ];

        for (element, coords, precisions) in cases {
            let ty = DataType::qbit(element.clone(), coords.len() as u32, None).unwrap();
            let DataType::QBit(def) = &ty else {
                unreachable!()
            };
            let value = Value::Array(coords.to_vec().into_boxed_slice());
            let planes = Planes::of(def);
            let transposed = transpose_rows(&ty, def, &planes, &[&value]).unwrap();
            let plane_slices: Vec<&[u8]> = (0..planes.count())
                .map(|p| plane(&planes, &transposed, p).next().unwrap())
                .collect();

            for &precision in *precisions {
                let direct = approximate_qbit(def, &value, precision, coords.len()).unwrap();
                let selected: Vec<Option<&[u8]>> = (0..planes.count())
                    .map(|p| ((p % planes.bits) < precision as usize).then_some(plane_slices[p]))
                    .collect();
                let mut from_planes = Vec::new();
                untranspose_rows_approx(
                    def,
                    &planes,
                    &selected,
                    1,
                    precision,
                    coords.len(),
                    &mut from_planes,
                );
                let direct_items = direct.as_slice().unwrap();
                let plane_items = from_planes[0].as_slice().unwrap();
                assert_eq!(direct_items.len(), plane_items.len());
                for (a, b) in direct_items.iter().zip(plane_items) {
                    match (a, b) {
                        (Value::Float64(x), Value::Float64(y)) => {
                            assert_eq!(
                                x.to_bits(),
                                y.to_bits(),
                                "mismatch for {ty} at precision {precision}: {x} vs {y}"
                            );
                        }
                        _ => assert_eq!(
                            a, b,
                            "mismatch for {ty} at precision {precision}: {a:?} vs {b:?}"
                        ),
                    }
                }
            }
        }
    }
}
