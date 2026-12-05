/*! Incremental binary_rows name and type headers with bounded allocation. */

use coordinator_types::{DataType, Error, ErrorCode, Result};

use crate::format::HeaderMode;
use crate::input::InputSchema;
use crate::leb128::read_var_uint_with_eof;

/** A binary header that commits only complete counts, names, and type names. */
pub(crate) struct BinaryHeader {
    mode: HeaderMode,
    count: Option<usize>,
    names: Vec<String>,
    types: Vec<DataType>,
    consumed: usize,
}

impl BinaryHeader {
    pub(crate) fn new(mode: HeaderMode) -> Self {
        Self {
            mode,
            count: None,
            names: Vec::new(),
            types: Vec::new(),
            consumed: 0,
        }
    }

    /** Read as much of the header as is complete, returning whether it is ready. */
    pub(crate) fn read(&mut self, input: &mut &[u8], limit: usize) -> Result<bool> {
        self.read_items(input, limit)
    }

    /** Bytes committed to complete header items, excluding a partial trailing item. */
    pub(crate) fn consumed(&self) -> usize {
        self.consumed
    }

    /** The parsed header in source order, with `Nothing` when types are absent. */
    pub(crate) fn schema(&self) -> InputSchema {
        self.names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                crate::input::InputColumn::new(
                    name,
                    self.types.get(index).cloned().unwrap_or(DataType::Nothing),
                )
            })
            .collect()
    }

    fn read_items(&mut self, input: &mut &[u8], limit: usize) -> Result<bool> {
        if self.count.is_none() {
            let before = input.len();
            let count = read_var_uint_with_eof(input, ErrorCode::AttemptToReadAfterEof)?;
            let used = before - input.len();
            if used > limit - self.consumed {
                return Err(record_too_large());
            }
            self.consumed += used;
            let count = usize::try_from(count).map_err(|_| record_too_large())?;
            if count > limit - self.consumed {
                return Err(record_too_large());
            }
            self.count = Some(count);
            self.names.reserve(count.min(1024));
            if self.mode == HeaderMode::NamesAndTypes {
                self.types.reserve(count.min(1024));
            }
        }
        let count = self.count.expect("the count was read");
        while self.names.len() < count {
            let before = input.len();
            let name = read_string(input, limit - self.consumed)?;
            self.consumed += before - input.len();
            self.names.push(name);
        }
        if self.mode == HeaderMode::NamesAndTypes {
            while self.types.len() < count {
                let before = input.len();
                let data_type = read_string(input, limit - self.consumed)?;
                self.consumed += before - input.len();
                self.types.push(DataType::from_name(&data_type)?);
            }
        }
        Ok(true)
    }
}

fn read_string(input: &mut &[u8], limit: usize) -> Result<String> {
    let original = *input;
    let result = (|| {
        let length = read_var_uint_with_eof(input, ErrorCode::AttemptToReadAfterEof)?;
        let prefix_bytes = original.len() - input.len();
        if prefix_bytes > limit {
            return Err(record_too_large());
        }
        let length = usize::try_from(length).map_err(|_| record_too_large())?;
        if length > limit - prefix_bytes {
            return Err(record_too_large());
        }
        if length > input.len() {
            return Err(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                "binary_rows header ends inside a string",
            ));
        }
        let text = std::str::from_utf8(&input[..length]).map_err(|_| {
            Error::new(
                ErrorCode::IncorrectData,
                "binary_rows header string is not valid UTF-8",
            )
        })?;
        *input = &input[length..];
        Ok(text.to_owned())
    })();
    if result
        .as_ref()
        .is_err_and(|error| error.error_code() == ErrorCode::AttemptToReadAfterEof)
    {
        *input = original;
    }
    result
}

fn record_too_large() -> Error {
    Error::new(
        ErrorCode::FormatError,
        "Input record exceeds the configured size limit",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_strings_do_not_advance_the_input() {
        let mut header = BinaryHeader::new(HeaderMode::Names);
        let bytes = [1, 4, b'i'];
        let mut input = &bytes[..];
        let error = header.read(&mut input, 1024).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
        assert_eq!(input, &bytes[1..]);
        assert_eq!(header.consumed(), 1);

        let mut complete = &bytes[1..];
        let error = header.read(&mut complete, 1024).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::AttemptToReadAfterEof);
        assert_eq!(complete, &bytes[1..]);
        assert_eq!(header.consumed(), 1);
    }

    #[test]
    fn oversized_counts_and_strings_fail_before_allocation() {
        let mut header = BinaryHeader::new(HeaderMode::NamesAndTypes);
        let error = header.read(&mut &[128, 2][..], 16).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
        let mut header = BinaryHeader::new(HeaderMode::Names);
        let error = header.read(&mut &[1, 17][..], 16).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);

        let bytes = [
            2, 1, b'a', 8, b'b', b'b', b'b', b'b', b'b', b'b', b'b', b'b',
        ];
        let mut header = BinaryHeader::new(HeaderMode::Names);
        let error = header.read(&mut &bytes[..], 4).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::FormatError);
        assert_eq!(header.consumed(), 3);
        assert_eq!(header.names, ["a"]);
    }
}
