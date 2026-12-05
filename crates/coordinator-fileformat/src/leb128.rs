use coordinator_types::{Error, ErrorCode, Result};

/** The most bytes a `VarUInt` of a `u64` takes: ten groups of seven bits. */
pub const MAX_VAR_UINT_LEN: usize = 10;

/**
 * Append `v` as a `VarUInt`.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::leb128::write_var_uint;
 *
 * let mut out = Vec::new();
 * write_var_uint(1024, &mut out);
 * assert_eq!(out, [0x80, 0x08]);
 * ```
 */
#[inline]
pub fn write_var_uint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/**
 * Read a `VarUInt` from the front of `input`, advancing it past the bytes read.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when `input` ends inside the number, or the number has more than ten
 * bytes or does not fit a `u64`. Use [`read_var_uint_with_eof`] to select another EOF code.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::leb128::read_var_uint;
 *
 * let mut input = &[0x80, 0x08, 0xff][..];
 * assert_eq!(read_var_uint(&mut input).unwrap(), 1024);
 * assert_eq!(input, [0xff]);
 * ```
 */
#[inline]
pub fn read_var_uint(input: &mut &[u8]) -> Result<u64> {
    read_var_uint_with_eof(input, ErrorCode::FormatError)
}

/** Read a VarUInt, using `eof` when the input ends before its terminating byte. */
#[inline]
pub fn read_var_uint_with_eof(input: &mut &[u8], eof: ErrorCode) -> Result<u64> {
    let mut v = 0u64;
    for (i, &byte) in input.iter().enumerate().take(MAX_VAR_UINT_LEN) {
        let group = u64::from(byte & 0x7f);
        // The tenth byte holds the single top bit of a u64.
        if i == MAX_VAR_UINT_LEN - 1 && group > 1 {
            break;
        }
        v |= group << (7 * i);
        if byte & 0x80 == 0 {
            *input = &input[i + 1..];
            return Ok(v);
        }
    }
    if input.len() < MAX_VAR_UINT_LEN {
        return Err(Error::new(
            eof,
            "a VarUInt ends before its terminating byte",
        ));
    }
    Err(Error::new(
        ErrorCode::FormatError,
        "a VarUInt is longer than a 64-bit number",
    ))
}

/**
 * Append `v` as a `VarInt`: the zigzag mapping onto a `VarUInt`.
 *
 * # Examples
 *
 * ```
 * use coordinator_fileformat::leb128::{read_var_int, write_var_int};
 *
 * let mut out = Vec::new();
 * write_var_int(-1, &mut out);
 * assert_eq!(out, [0x01]);
 * assert_eq!(read_var_int(&mut &out[..]).unwrap(), -1);
 * ```
 */
#[inline]
pub fn write_var_int(v: i64, out: &mut Vec<u8>) {
    write_var_uint(((v << 1) ^ (v >> 63)) as u64, out);
}

/**
 * Read a `VarInt` from the front of `input`, advancing it past the bytes read.
 *
 * # Errors
 *
 * `FORMAT_ERROR` as [`read_var_uint`].
 */
#[inline]
pub fn read_var_int(input: &mut &[u8]) -> Result<i64> {
    let v = read_var_uint(input)?;
    Ok((v >> 1) as i64 ^ -((v & 1) as i64))
}

/** Read a zigzag VarInt, using `eof` when its bytes are incomplete. */
#[inline]
pub fn read_var_int_with_eof(input: &mut &[u8], eof: ErrorCode) -> Result<i64> {
    let v = read_var_uint_with_eof(input, eof)?;
    Ok((v >> 1) as i64 ^ -((v & 1) as i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsigned_values_round_trip_at_every_length() {
        for v in [
            0,
            1,
            127,
            128,
            16_383,
            16_384,
            u32::MAX as u64,
            1 << 56,
            u64::MAX,
        ] {
            let mut out = Vec::new();
            write_var_uint(v, &mut out);
            assert_eq!(
                out.len(),
                (64 - v.leading_zeros() as usize).div_ceil(7).max(1)
            );
            let mut input = &out[..];
            assert_eq!(read_var_uint(&mut input).unwrap(), v);
            assert!(input.is_empty());
        }
    }

    #[test]
    fn signed_values_zigzag() {
        for v in [0, -1, 1, -64, 64, i64::MIN, i64::MAX] {
            let mut out = Vec::new();
            write_var_int(v, &mut out);
            assert_eq!(read_var_int(&mut &out[..]).unwrap(), v);
        }
    }

    #[test]
    fn truncated_and_oversized_numbers_have_distinct_errors() {
        for bytes in [
            &[0x80][..],
            &[],
            &[0xff; 10][..],
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02][..],
        ] {
            let err = read_var_uint(&mut &bytes[..]).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::FormatError);
        }
        for bytes in [&[0x80][..], &[]] {
            let err = read_var_uint_with_eof(&mut &bytes[..], ErrorCode::AttemptToReadAfterEof)
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::AttemptToReadAfterEof);
        }
    }
}
