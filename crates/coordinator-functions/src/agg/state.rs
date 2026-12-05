/*!
 * The pieces the aggregate state formats are made of, and the errors of reading them.
 *
 * An aggregate's state leaves its group as bytes
 * ([`write_state`](coordinator_expr::AggregateAccumulator::write_state)) and comes back
 * into another group ([`merge_state`](coordinator_expr::AggregateAccumulator::merge_state)),
 * which reads it from the front of a byte slice and advances the slice past it. Every
 * format uses numbers that are
 * little-endian, its counts and lengths `VarUInt`s (LEB128), and its values in
 * `RowBinary` ([`coordinator_fileformat::value_codec`]). A state that ends too soon or
 * holds a value no state has is `FORMAT_ERROR`.
 *
 * The zero-length state is the state over no rows of every aggregate: it is the value
 * an `AggregateFunction` type takes by default (`DataType::default_value`), which a
 * column holds when a row gives it no value. [`merge_whole_state`] reads it as such.
 */

use coordinator_expr::AggregateAccumulator;
use coordinator_fileformat::leb128;
use coordinator_types::{Error, ErrorCode, Result};

pub(crate) use coordinator_fileformat::leb128::write_var_uint;

/**
 * Fold the whole state `state` into the group `acc`: nothing for the zero-length state,
 * else one state that must take every byte.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when `state` is not one state of the group's aggregate: what
 * [`merge_state`](AggregateAccumulator::merge_state) refuses, or bytes left after it.
 *
 * # Examples
 *
 * `sumMerge` over a `UInt64` sum's states: `05 00 00 00 00 00 00 00` adds 5, the empty
 * state adds nothing, and `05` (a sum cut short) or nine bytes are `FORMAT_ERROR`.
 */
pub(crate) fn merge_whole_state(acc: &mut dyn AggregateAccumulator, state: &[u8]) -> Result<()> {
    if state.is_empty() {
        return Ok(());
    }
    let mut input = state;
    acc.merge_state(&mut input)?;
    if !input.is_empty() {
        return Err(corrupt(format!(
            "{} bytes are left after the state",
            input.len()
        )));
    }
    Ok(())
}

/** The error of a state that cannot be read: `FORMAT_ERROR`, saying what is wrong. */
pub(crate) fn corrupt(what: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::FormatError,
        format!("malformed aggregate state: {what}"),
    )
}

/** Prefix a reading error from another codec as an error in an aggregate state, keeping its code. */
pub(crate) fn in_state(e: Error) -> Error {
    e.with_context("malformed aggregate state")
}

/** Read `N` bytes, a fixed-width number, from the front of `input`. */
pub(crate) fn read_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk::<N>()
        .ok_or_else(|| corrupt("the state ends inside a number"))?;
    *input = rest;
    Ok(*bytes)
}

/** Read a `u64` written little-endian. */
pub(crate) fn read_u64(input: &mut &[u8]) -> Result<u64> {
    read_array(input).map(u64::from_le_bytes)
}

/** Read a flag byte: 0 for `false`, 1 for `true`; `what` names the flag for the error. */
pub(crate) fn read_flag(input: &mut &[u8], what: &str) -> Result<bool> {
    match read_array::<1>(input)? {
        [0] => Ok(false),
        [1] => Ok(true),
        [other] => Err(corrupt(format!("{what} is {other}, not 0 or 1"))),
    }
}

/** Read a `VarUInt` count or length. */
pub(crate) fn read_var_uint(input: &mut &[u8]) -> Result<u64> {
    leb128::read_var_uint(input).map_err(in_state)
}

/** Read a `VarUInt` length and that many bytes. */
pub(crate) fn read_string<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = read_var_uint(input)?;
    match usize::try_from(len) {
        Ok(len) if len <= input.len() => {
            let (bytes, rest) = input.split_at(len);
            *input = rest;
            Ok(bytes)
        }
        _ => Err(corrupt(format!(
            "a length of {len} is more than the {} bytes left",
            input.len()
        ))),
    }
}

/** Write `bytes` as a `VarUInt` length and the bytes. */
pub(crate) fn write_string(bytes: &[u8], out: &mut Vec<u8>) {
    write_var_uint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

#[cfg(test)]
mod tests {
    use coordinator_types::ErrorCode;

    use super::*;

    #[test]
    fn readers_advance_and_refuse_short_input() {
        let mut input = &[5, 0, 0, 0, 0, 0, 0, 0, 1, 2, b'a', b'b'][..];
        assert_eq!(read_u64(&mut input).unwrap(), 5);
        assert!(read_flag(&mut input, "the flag").unwrap());
        assert_eq!(read_string(&mut input).unwrap(), b"ab");
        assert!(input.is_empty());
        assert_eq!(
            read_u64(&mut &[1, 2][..]).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            read_flag(&mut &[2][..], "the flag")
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            read_string(&mut &[3, b'a'][..]).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            read_var_uint(&mut &[0x80][..]).unwrap_err().error_code(),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn strings_round_trip() {
        let mut out = Vec::new();
        write_string(b"xyz", &mut out);
        assert_eq!(out, [3, b'x', b'y', b'z']);
        assert_eq!(read_string(&mut &out[..]).unwrap(), b"xyz");
    }
}
