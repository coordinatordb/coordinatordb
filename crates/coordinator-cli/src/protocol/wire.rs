/*!
 * Low-level frame I/O, binary size formatting, varint/length-prefixed slice codecs,
 * and error frame encoding/decoding for the native wire protocol.
 */

use super::{MAX_FRAME, STATUS_ERROR, STATUS_OK};
use coordinator::{Error, ErrorCode};
use coordinator_columns::WireCompression;
use coordinator_fileformat::leb128;
use std::io::{self, IoSlice, Read, Write};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(super) fn write_varint(value: u64, out: &mut Vec<u8>) {
    leb128::write_var_uint(value, out);
}

/** A byte count in the largest binary unit that keeps the number at least one. */
pub(crate) fn binary_size(bytes: u64) -> String {
    const UNITS: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.2} {}", UNITS[unit])
}

/** An exact binary size such as `16 MiB`, or plain bytes for other values. */
pub(crate) fn message_size(bytes: usize) -> String {
    const UNITS: [(&str, usize); 4] = [
        ("GiB", 1 << 30),
        ("MiB", 1 << 20),
        ("KiB", 1 << 10),
        ("B", 1),
    ];
    for (name, size) in UNITS {
        if bytes >= size && bytes.is_multiple_of(size) {
            return format!("{} {name}", bytes / size);
        }
    }
    format!("{bytes} B")
}

pub(super) fn result_too_large(max_message: usize) -> String {
    format!(
        "result exceeds the {} response limit",
        message_size(max_message)
    )
}

pub(super) fn frame_too_large(max_message: usize) -> String {
    format!("frame exceeds the {} limit", message_size(max_message))
}

/** The bytes of an error response before its text: the status and the 2-byte code. */
pub(super) const ERROR_HEADER: usize = 3;

/**
 * Write the response `payload` as one frame and flush it.
 *
 * # Errors
 *
 * The errors of [`write_parts`]: `payload` is longer than [`MAX_FRAME`]
 * ([`ErrorCode::ResponseTooLarge`]; the response builders never produce one), or
 * the writer fails.
 *
 * # Examples
 *
 * ```text
 * write_frame(&mut stream, &response)?;   // sends the 4-byte length + the payload
 * ```
 */
#[cfg(test)]
pub fn write_frame(writer: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    write_frame_with_limit(writer, payload, MAX_FRAME)
}

/** [`write_frame`] with `max_message` as the payload ceiling. */
#[cfg(test)]
pub fn write_frame_with_limit(
    writer: &mut impl Write,
    payload: &[u8],
    max_message: usize,
) -> io::Result<()> {
    write_parts(writer, &[payload], ErrorCode::ResponseTooLarge, max_message)
}

/** Asynchronous response frame writer sending a 4-byte big-endian length prefix and `payload`. */
pub async fn write_frame_with_limit_async(
    writer: &mut (impl AsyncWrite + Unpin),
    payload: &[u8],
    max_message: usize,
) -> io::Result<()> {
    if payload.len() > max_message {
        let error = Error::new(ErrorCode::ResponseTooLarge, result_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    let header = (payload.len() as u32).to_be_bytes();
    writer.write_all(&header).await?;
    writer.write_all(payload).await?;
    writer.flush().await
}

/** Build an empty [`STATUS_OK`] response (used by `REQUEST_PREPARE` / `REQUEST_DEALLOCATE`). */
pub fn ok_empty_response() -> Vec<u8> {
    vec![STATUS_OK]
}

pub(super) fn take_byte(input: &mut &[u8]) -> Option<u8> {
    let (&b, rest) = input.split_first()?;
    *input = rest;
    Some(b)
}

pub(super) fn take_be_u16(input: &mut &[u8]) -> Option<u16> {
    let (bytes, rest) = input.split_first_chunk::<2>()?;
    *input = rest;
    Some(u16::from_be_bytes(*bytes))
}

pub(super) fn take_be_u32(input: &mut &[u8]) -> Option<u32> {
    let (bytes, rest) = input.split_first_chunk::<4>()?;
    *input = rest;
    Some(u32::from_be_bytes(*bytes))
}

pub(super) fn take_long_str<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let len = take_be_u32(input)? as usize;
    let (bytes, rest) = input.split_at_checked(len)?;
    *input = rest;
    std::str::from_utf8(bytes).ok()
}

pub(super) fn push_long_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

/** Encode a [`WireCompression`] discriminant for inter-node wire headers. */
pub(super) const fn wire_compression_code(compression: WireCompression) -> u8 {
    match compression {
        WireCompression::None => 0,
        WireCompression::Lz4 => 1,
        WireCompression::Zstd => 2,
    }
}

/** Decode a [`WireCompression`] discriminant from an inter-node wire header. */
pub(super) const fn wire_compression_from_code(code: u8) -> Option<WireCompression> {
    match code {
        0 => Some(WireCompression::None),
        1 => Some(WireCompression::Lz4),
        2 => Some(WireCompression::Zstd),
        _ => None,
    }
}

/** Decode a `STATUS_ERROR` body into a typed [`Error`]. */
pub(super) fn decode_wire_error(body: &[u8], context: &str) -> Error {
    if let Some((code_num, text)) = decode_error(body) {
        let code = ErrorCode::from_number(code_num).unwrap_or(ErrorCode::InternalError);
        let message = text
            .strip_prefix("CoordinatorDB::Exception [")
            .and_then(|rest| rest.split_once("]: ").map(|(_, msg)| msg))
            .unwrap_or(text);
        Error::new(code, message.to_owned())
    } else {
        Error::new(
            ErrorCode::ProtocolError,
            format!("invalid {context} error response"),
        )
    }
}

pub(super) fn take_u8(input: &mut &[u8]) -> Option<u8> {
    let (&byte, rest) = input.split_first()?;
    *input = rest;
    Some(byte)
}

pub(super) fn take_be_u64(input: &mut &[u8]) -> Option<u64> {
    let (bytes, rest) = input.split_first_chunk::<8>()?;
    *input = rest;
    Some(u64::from_be_bytes(*bytes))
}

pub(super) fn take_be_u128(input: &mut &[u8]) -> Option<u128> {
    let (bytes, rest) = input.split_first_chunk::<16>()?;
    *input = rest;
    Some(u128::from_be_bytes(*bytes))
}

pub(super) fn take_str_ref<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let (len_bytes, rest) = input.split_first_chunk::<2>()?;
    let len = usize::from(u16::from_be_bytes(*len_bytes));
    let (str_bytes, tail) = rest.split_at_checked(len)?;
    *input = tail;
    std::str::from_utf8(str_bytes).ok()
}

/**
 * Write one frame whose payload is the concatenation of `parts`, and flush it.
 *
 * The header and the parts go out in one vectored write, so a small frame leaves
 * as a single TCP segment even with `TCP_NODELAY` set, and no part is copied.
 *
 * # Parameters
 *
 * * `too_large` - the code of the error for a payload over the limit:
 *   [`ErrorCode::RequestTooLarge`] for a request, [`ErrorCode::ResponseTooLarge`]
 *   for a response.
 *
 * # Errors
 *
 * * [`io::ErrorKind::InvalidInput`] wrapping the `too_large` error - the payload is
 *   longer than [`MAX_FRAME`]; nothing is written. `Error::from` gives the code back.
 * * [`io::ErrorKind::WriteZero`] - the writer stopped accepting bytes.
 * * Any other error of `writer` (for a socket: `BrokenPipe`, `ConnectionReset`, ...).
 */
pub(super) fn write_parts(
    writer: &mut impl Write,
    parts: &[&[u8]],
    too_large: ErrorCode,
    max_message: usize,
) -> io::Result<()> {
    let length: usize = parts.iter().map(|part| part.len()).sum();
    if length > max_message {
        let error = Error::new(too_large, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    // Configured limits fit in u32, so the cast is lossless after the check above.
    let header = (length as u32).to_be_bytes();
    // The header plus at most three parts (kind, cursor or version, text): no
    // allocation.
    debug_assert!(parts.len() <= 5, "write_parts takes at most five parts");
    let mut slices = [IoSlice::new(&[]); 6];
    slices[0] = IoSlice::new(&header);
    for (slice, part) in slices[1..].iter_mut().zip(parts) {
        *slice = IoSlice::new(part);
    }
    let mut slices = &mut slices[..=parts.len()];
    while !slices.is_empty() {
        match writer.write_vectored(slices) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => IoSlice::advance_slices(&mut slices, written),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    writer.flush()
}

/**
 * Read one frame and return its payload.
 *
 * # Returns
 *
 * `Some(payload)` for a whole frame, or `None` when the peer closed the connection
 * before the first byte of a frame (a clean disconnect).
 *
 * # Errors
 *
 * * [`io::ErrorKind::UnexpectedEof`] - the connection closed in the middle of a frame.
 * * [`io::ErrorKind::InvalidData`] wrapping an [`ErrorCode::ProtocolError`] - the
 *   header announces more than [`MAX_FRAME`] bytes; the payload is not read.
 *   `Error::from` gives the code back.
 * * Any other error of `reader` (for a socket: `ConnectionReset`, a timeout, ...).
 *
 * # Examples
 *
 * ```text
 * while let Some(request) = read_frame(&mut stream)? {
 *     // handle one request
 * }
 * // the peer disconnected
 * ```
 */
pub fn read_frame(reader: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    read_frame_with_limit(reader, MAX_FRAME)
}

/** Asynchronous [`read_frame_with_limit`] returning `Ok(None)` on clean EOF before the header. */
pub async fn read_frame_with_limit_async(
    reader: &mut (impl AsyncRead + Unpin),
    max_message: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; 4];
    let mut filled = 0usize;
    while filled < header.len() {
        match reader.read(&mut header[filled..]).await {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > max_message {
        let error = Error::new(ErrorCode::ProtocolError, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidData, error));
    }
    // Grow `payload` incrementally in bounded chunks so a stalled peer sending only a
    // 4-byte length prefix cannot pin `max_message` bytes of heap memory per connection.
    const FRAME_READ_CHUNK: usize = 64 * 1024;
    let mut payload = Vec::with_capacity(length.min(FRAME_READ_CHUNK));
    while payload.len() < length {
        let step = (length - payload.len()).min(FRAME_READ_CHUNK);
        let start = payload.len();
        payload.resize(start + step, 0);
        reader.read_exact(&mut payload[start..start + step]).await?;
    }
    Ok(Some(payload))
}

/** [`read_frame`] with `max_message` as the payload ceiling. */
pub fn read_frame_with_limit(
    reader: &mut impl Read,
    max_message: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0; 4];
    let mut filled = 0;
    // A hand-rolled loop instead of `read_exact`: EOF before the first header byte is
    // a clean disconnect, while EOF after it is a torn frame.
    while filled < header.len() {
        match reader.read(&mut header[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > max_message {
        let error = Error::new(ErrorCode::ProtocolError, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidData, error));
    }
    const FRAME_READ_CHUNK: usize = 64 * 1024;
    let mut payload = Vec::with_capacity(length.min(FRAME_READ_CHUNK));
    while payload.len() < length {
        let step = (length - payload.len()).min(FRAME_READ_CHUNK);
        let start = payload.len();
        payload.resize(start + step, 0);
        reader.read_exact(&mut payload[start..start + step])?;
    }
    Ok(Some(payload))
}

pub(super) fn push_short_str(buf: &mut Vec<u8>, s: &str) {
    let len = s.floor_char_boundary(usize::from(u16::MAX));
    buf.extend_from_slice(&(len as u16).to_be_bytes());
    buf.extend_from_slice(&s.as_bytes()[..len]);
}

pub(super) fn read_short_str(rest: &mut &[u8]) -> Option<String> {
    if rest.len() < 2 {
        return None;
    }
    let len = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    *rest = &rest[2..];
    if rest.len() < len {
        return None;
    }
    let text = std::str::from_utf8(&rest[..len]).ok()?.to_owned();
    *rest = &rest[len..];
    Some(text)
}

/**
 * Build an error response: [`STATUS_ERROR`], the error's permanent code as a 2-byte
 * big-endian number, and its full text (`Display`) in UTF-8.
 *
 * The text is the line every channel shows, so the client prints it as it is and
 * the server logs the same line; the number lets a program branch on the code
 * without reading the text.
 *
 * # Returns
 *
 * The payload. An error whose text would push the payload past [`MAX_FRAME`] is
 * replaced by an [`ErrorCode::ResponseTooLarge`] error that names the original
 * code, so the payload always fits in a frame. [`decode_error`] reads it back.
 *
 * # Examples
 *
 * ```text
 * error_response(&Error::new(ErrorCode::UnknownTable, "Unknown table t"))
 *     -> 01  03 EA  "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t"
 * ```
 */
#[cfg(test)]
pub fn error_response(error: &Error) -> Vec<u8> {
    error_response_with_limit(error, MAX_FRAME)
}

/** [`error_response`] with `max_message` as the payload ceiling. */
pub fn error_response_with_limit(error: &Error, max_message: usize) -> Vec<u8> {
    let text = error.to_string();
    if ERROR_HEADER + text.len() > max_message {
        // The replacement is a short fixed message, so it fits the minimum frame.
        let message = format!(
            "the text of error {} ({}) exceeds the {} response limit",
            error.code(),
            error.name(),
            message_size(max_message)
        );
        let replacement = Error::new(ErrorCode::ResponseTooLarge, message);
        return encode_error(replacement.code(), &replacement.to_string());
    }
    encode_error(error.code(), &text)
}

/** The error response payload for the code number `code` and the full text `text`. */
fn encode_error(code: u16, text: &str) -> Vec<u8> {
    let mut payload = Vec::with_capacity(ERROR_HEADER + text.len());
    payload.push(STATUS_ERROR);
    payload.extend_from_slice(&code.to_be_bytes());
    payload.extend_from_slice(text.as_bytes());
    payload
}

/**
 * Decode the body of an error response (everything after the [`STATUS_ERROR`]
 * byte).
 *
 * # Returns
 *
 * The code number and the full text, or `None` when the body is shorter than the
 * code or the text is not UTF-8. The number is returned as sent, not as an
 * [`ErrorCode`]: a server of a later release may send a code this build does not
 * know, and its text still prints as it is.
 *
 * # Examples
 *
 * ```text
 * decode_error(b"\x03\xEACoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: ...")
 *     -> Some((1002, "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: ..."))
 * decode_error(b"\x03")                    -> None
 * ```
 */
pub fn decode_error(body: &[u8]) -> Option<(u16, &str)> {
    let (code, text) = body.split_first_chunk::<2>()?;
    Some((u16::from_be_bytes(*code), std::str::from_utf8(text).ok()?))
}

/** Split a leading varint off `bytes`: its value as `usize` and the rest. */
pub(super) fn split_varint(mut bytes: &[u8]) -> Option<(usize, &[u8])> {
    let value = leb128::read_var_uint(&mut bytes).ok()?;
    Some((usize::try_from(value).ok()?, bytes))
}

/** Split a varint-length-prefixed UTF-8 text off `bytes`: the text and the rest. */
pub(super) fn split_text(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let (text, rest) = split_record(bytes)?;
    Some((std::str::from_utf8(text).ok()?, rest))
}

/**
 * Split the length-prefixed bytes at the start of `bytes` (a row, a name) from the
 * rest.
 *
 * # Returns
 *
 * The prefixed bytes and the rest, or `None` when `bytes` is empty or holds less than
 * the prefix announces.
 */
pub(super) fn split_record(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = split_varint(bytes)?;
    rest.split_at_checked(length)
}
