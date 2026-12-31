use coordinator_types::{Error, ErrorCode, Result};

/** A lossless byte transform applied before the block compression method. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Transform {
    pub kind: TransformKind,
    pub width: u8,
}

impl Transform {
    pub fn new(kind: TransformKind, width: u8) -> Result<Self> {
        if !matches!(width, 1 | 2 | 4 | 8 | 16) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!("codec element width must be 1, 2, 4, 8, or 16, not {width}"),
            ));
        }
        if matches!(kind, TransformKind::Gorilla) && !matches!(width, 4 | 8) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "Gorilla requires Float32 or Float64 elements",
            ));
        }
        Ok(Self { kind, width })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TransformKind {
    Delta = 1,
    DoubleDelta = 2,
    Gorilla = 3,
    T64 = 4,
}

impl TransformKind {
    pub fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Delta),
            2 => Some(Self::DoubleDelta),
            3 => Some(Self::Gorilla),
            4 => Some(Self::T64),
            _ => None,
        }
    }
}

pub fn encode(transform: Transform, input: &[u8]) -> Result<Vec<u8>> {
    check_elements(transform, input)?;
    match transform.kind {
        TransformKind::Delta => delta(input, transform.width as usize, false),
        TransformKind::DoubleDelta => delta(input, transform.width as usize, true),
        TransformKind::T64 => t64(input, transform.width as usize),
        TransformKind::Gorilla => gorilla(input, transform.width as usize),
    }
}

/** Maximum encoded byte length that `transform` can legitimately produce from `input_len` raw bytes. */
pub fn max_encoded_len(transform: Transform, input_len: usize) -> Result<usize> {
    let width = transform.width as usize;
    match transform.kind {
        TransformKind::Delta | TransformKind::DoubleDelta => Ok(input_len),
        TransformKind::T64 => input_len
            .checked_add(2 + width)
            .ok_or_else(|| corrupt("T64 encoded length bound overflows")),
        TransformKind::Gorilla => {
            let elements = input_len / width;
            elements
                .checked_mul(width + 1)
                .and_then(|n| n.checked_add(8))
                .ok_or_else(|| corrupt("Gorilla encoded length bound overflows"))
        }
    }
}

#[cfg(test)]
pub fn decode(transform: Transform, input: &[u8]) -> Result<Vec<u8>> {
    decode_bounded(transform, input, usize::MAX)
}

/** Decode `transform`, rejecting any header claiming more than `max_output_len` bytes before allocating. */
pub fn decode_bounded(
    transform: Transform,
    input: &[u8],
    max_output_len: usize,
) -> Result<Vec<u8>> {
    match transform.kind {
        TransformKind::Delta => {
            if input.len() > max_output_len {
                return Err(corrupt("Delta output length exceeds bound"));
            }
            undo_delta(input, transform.width as usize, false)
        }
        TransformKind::DoubleDelta => {
            if input.len() > max_output_len {
                return Err(corrupt("DoubleDelta output length exceeds bound"));
            }
            undo_delta(input, transform.width as usize, true)
        }
        TransformKind::T64 => undo_t64(input, transform.width as usize, max_output_len),
        TransformKind::Gorilla => undo_gorilla(input, transform.width as usize, max_output_len),
    }
}

fn check_elements(transform: Transform, input: &[u8]) -> Result<()> {
    if transform.width == 0 || !input.len().is_multiple_of(transform.width as usize) {
        return Err(corrupt("transform input does not contain whole elements"));
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::CannotDecompress, message.into())
}

fn read_uint(bytes: &[u8]) -> u128 {
    let mut wide = [0u8; 16];
    wide[..bytes.len()].copy_from_slice(bytes);
    u128::from_le_bytes(wide)
}

fn write_uint(value: u128, width: usize, out: &mut [u8]) {
    out.copy_from_slice(&value.to_le_bytes()[..width]);
}

fn mask(width: usize) -> u128 {
    if width == 16 {
        u128::MAX
    } else {
        (1u128 << (width * 8)) - 1
    }
}

fn delta(input: &[u8], width: usize, twice: bool) -> Result<Vec<u8>> {
    let count = input.len() / width;
    let mut out = vec![0; input.len()];
    let mask = mask(width);
    for row in 0..count {
        let current = read_uint(&input[row * width..(row + 1) * width]);
        let order = 1;
        let previous = if row < order {
            0
        } else {
            read_uint(&input[(row - order) * width..(row - order + 1) * width])
        };
        let previous_delta = if !twice || row < 2 {
            0
        } else {
            let at = row - 1;
            let value = read_uint(&input[at * width..(at + 1) * width]);
            let before = read_uint(&input[(at - 1) * width..at * width]);
            value.wrapping_sub(before) & mask
        };
        let value = if twice && row >= 1 {
            let first = current.wrapping_sub(previous) & mask;
            if row == 1 {
                first
            } else {
                first.wrapping_sub(previous_delta) & mask
            }
        } else {
            current.wrapping_sub(previous) & mask
        };
        write_uint(value, width, &mut out[row * width..(row + 1) * width]);
    }
    Ok(out)
}

fn undo_delta(input: &[u8], width: usize, twice: bool) -> Result<Vec<u8>> {
    check_elements(
        Transform::new(
            if twice {
                TransformKind::DoubleDelta
            } else {
                TransformKind::Delta
            },
            width as u8,
        )?,
        input,
    )?;
    let count = input.len() / width;
    let mut out = vec![0; input.len()];
    let mask = mask(width);
    for row in 0..count {
        let encoded = read_uint(&input[row * width..(row + 1) * width]);
        let value = if !twice {
            let previous = if row == 0 {
                0
            } else {
                read_uint(&out[(row - 1) * width..row * width])
            };
            encoded.wrapping_add(previous) & mask
        } else if row == 0 {
            encoded
        } else if row == 1 {
            let first = read_uint(&out[..width]);
            encoded.wrapping_add(first) & mask
        } else {
            let previous = read_uint(&out[(row - 1) * width..row * width]);
            let before = read_uint(&out[(row - 2) * width..(row - 1) * width]);
            let previous_delta = previous.wrapping_sub(before) & mask;
            encoded.wrapping_add(previous_delta).wrapping_add(previous) & mask
        };
        write_uint(value, width, &mut out[row * width..(row + 1) * width]);
    }
    Ok(out)
}

fn t64(input: &[u8], width: usize) -> Result<Vec<u8>> {
    let count = input.len() / width;
    let values = (0..count)
        .map(|row| read_uint(&input[row * width..(row + 1) * width]))
        .collect::<Vec<_>>();
    let base = values.iter().copied().min().unwrap_or(0);
    let differences = values
        .iter()
        .map(|value| value.wrapping_sub(base) & mask(width))
        .collect::<Vec<_>>();
    let largest = differences.iter().copied().max().unwrap_or(0);
    let stored = if count == 0 {
        0
    } else {
        (128 - largest.leading_zeros() as usize).div_ceil(8).max(1)
    };
    let mut out = Vec::with_capacity(2 + width + stored * count);
    out.push(width as u8);
    out.push(stored as u8);
    out.extend_from_slice(&base.to_le_bytes()[..width]);
    for value in differences {
        out.extend_from_slice(&value.to_le_bytes()[..stored]);
    }
    Ok(out)
}

fn undo_t64(input: &[u8], width: usize, max_output_len: usize) -> Result<Vec<u8>> {
    if input.len() < 2 + width || input[0] as usize != width {
        return Err(corrupt("invalid T64 header"));
    }
    let stored = input[1] as usize;
    let payload = &input[2 + width..];
    if stored > width
        || (stored == 0 && !payload.is_empty())
        || (stored != 0 && (payload.is_empty() || !payload.len().is_multiple_of(stored)))
    {
        return Err(corrupt("invalid T64 payload length"));
    }
    let base = read_uint(&input[2..2 + width]);
    let count = payload.len().checked_div(stored).unwrap_or(0);
    let output_len = count
        .checked_mul(width)
        .ok_or_else(|| corrupt("a T64 output length overflows"))?;
    if output_len > max_output_len {
        return Err(corrupt(format!(
            "T64 output length {output_len} exceeds chain bound {max_output_len}"
        )));
    }
    let mut out = vec![0; output_len];
    for row in 0..count {
        let difference = read_uint(&payload[row * stored..(row + 1) * stored]);
        write_uint(
            base.wrapping_add(difference) & mask(width),
            width,
            &mut out[row * width..(row + 1) * width],
        );
    }
    Ok(out)
}

fn gorilla(input: &[u8], width: usize) -> Result<Vec<u8>> {
    let count = input.len() / width;
    let mut out = Vec::with_capacity(input.len() + count);
    out.extend_from_slice(&(count as u64).to_le_bytes());
    let mut previous = 0u128;
    for row in 0..count {
        let value = read_uint(&input[row * width..(row + 1) * width]);
        let xor = value ^ previous;
        let bytes = if row == 0 {
            width
        } else {
            (128 - xor.leading_zeros() as usize).div_ceil(8)
        };
        out.push(bytes as u8);
        out.extend_from_slice(&xor.to_le_bytes()[..bytes]);
        previous = value;
    }
    Ok(out)
}

fn undo_gorilla(input: &[u8], width: usize, max_output_len: usize) -> Result<Vec<u8>> {
    let header: [u8; 8] = input
        .get(..8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| corrupt("truncated Gorilla header"))?;
    let count = usize::try_from(u64::from_le_bytes(header))
        .map_err(|_| corrupt("a Gorilla count overflows"))?;
    if count > input.len() - 8 {
        return Err(corrupt("a Gorilla count exceeds its payload"));
    }
    let output_len = count
        .checked_mul(width)
        .ok_or_else(|| corrupt("a Gorilla output length overflows"))?;
    if output_len > max_output_len {
        return Err(corrupt(format!(
            "Gorilla output length {output_len} exceeds chain bound {max_output_len}"
        )));
    }
    let mut at = 8;
    let mut out = vec![0; output_len];
    let mut previous = 0u128;
    for row in 0..count {
        let Some(&bytes) = input.get(at) else {
            return Err(corrupt("truncated Gorilla value"));
        };
        at += 1;
        let bytes = bytes as usize;
        if bytes > width || at + bytes > input.len() {
            return Err(corrupt("invalid Gorilla XOR width"));
        }
        let xor = read_uint(&input[at..at + bytes]);
        at += bytes;
        let value = if row == 0 { xor } else { xor ^ previous };
        write_uint(value, width, &mut out[row * width..(row + 1) * width]);
        previous = value;
    }
    if at != input.len() {
        return Err(corrupt("bytes follow a Gorilla payload"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_transform_round_trips_integer_edges() {
        for width in [1usize, 2, 4, 8, 16] {
            let mask = mask(width);
            let values = [
                0,
                1,
                2,
                mask / 2,
                mask / 2 + 1,
                mask.saturating_sub(1),
                mask,
                1,
            ];
            let mut input = Vec::new();
            for value in values {
                input.extend_from_slice(&value.to_le_bytes()[..width]);
            }
            for kind in [
                TransformKind::Delta,
                TransformKind::DoubleDelta,
                TransformKind::T64,
            ] {
                let transform = Transform::new(kind, width as u8).unwrap();
                let encoded = encode(transform, &input).unwrap();
                assert_eq!(
                    decode(transform, &encoded).unwrap(),
                    input,
                    "{kind:?} width {width}"
                );
            }
        }
    }

    #[test]
    fn gorilla_preserves_float_bits_and_repeated_values() {
        for (width, values) in [
            (
                4,
                vec![0u64, 0x8000_0000, 0x7fc0_0001, 0x7fc0_0001, 0xffff_ffff],
            ),
            (
                8,
                vec![
                    0,
                    0x8000_0000_0000_0000,
                    0x7ff8_0000_0000_0001,
                    0x7ff8_0000_0000_0001,
                    0xffff_ffff_ffff_ffff,
                ],
            ),
        ] {
            let mut input = Vec::new();
            for value in values {
                input.extend_from_slice(&value.to_le_bytes()[..width]);
            }
            let transform = Transform::new(TransformKind::Gorilla, width as u8).unwrap();
            let encoded = encode(transform, &input).unwrap();
            assert_eq!(decode(transform, &encoded).unwrap(), input);
        }
    }

    #[test]
    fn every_transform_round_trips_empty_input() {
        for width in [1usize, 2, 4, 8, 16] {
            for kind in [
                TransformKind::Delta,
                TransformKind::DoubleDelta,
                TransformKind::T64,
            ] {
                let transform = Transform::new(kind, width as u8).unwrap();
                let encoded = encode(transform, &[]).unwrap();
                assert_eq!(
                    decode(transform, &encoded).unwrap(),
                    Vec::<u8>::new(),
                    "{kind:?} width {width}"
                );
            }
        }
        for width in [4u8, 8] {
            let transform = Transform::new(TransformKind::Gorilla, width).unwrap();
            let encoded = encode(transform, &[]).unwrap();
            assert_eq!(decode(transform, &encoded).unwrap(), Vec::<u8>::new());
        }
    }

    #[test]
    fn t64_rejects_trailing_bytes_when_stored_is_zero_and_oversized_stored_width() {
        let transform = Transform::new(TransformKind::T64, 4).unwrap();
        let mut with_trailing = encode(transform, &[]).unwrap();
        with_trailing.push(0xaa);
        let err = decode(transform, &with_trailing).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);

        let oversized_stored = vec![4, 5, 0, 0, 0, 0, 1, 2, 3, 4, 5];
        let err = decode(transform, &oversized_stored).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::CannotDecompress);
    }
}
