/*! Incremental CSV, TSV, and VALUES framing into raw records. */

use coordinator_types::{Error, ErrorCode, Result};

use crate::format::{FormatFamily, InputFormat};
use crate::input::{InputField, InputRecord};

#[derive(Default)]
struct CsvState {
    in_quotes: bool,
    after_quote: bool,
    after_quote_space: bool,
    pending_cr: bool,
    at_field_start: bool,
    field: InputField,
    fields: Vec<InputField>,
    size: usize,
}

#[derive(Default)]
struct ValuesState {
    row: Vec<u8>,
    depth: usize,
    quote: Option<u8>,
    quote_escape: bool,
    quote_doubled: bool,
    block_comment: usize,
    block_comment_prev: Option<u8>,
    line_comment: bool,
    pending_outside_comment: Option<u8>,
    /** Active dollar-quoted string marker and the byte index in `row` where its body begins. */
    heredoc: Option<(Vec<u8>, usize)>,
    /** Last unquoted, non-comment byte inside the current row for comment-start detection. */
    prev_code_byte: Option<u8>,
    /** Earliest index in `row` that backward `$tag$` marker scanning may inspect. */
    heredoc_scan_floor: usize,
}

/** A decoder retaining only parser state and the current bounded record between chunks. */
pub struct DelimitedDecoder {
    family: FormatFamily,
    csv: CsvState,
    values: ValuesState,
    tsv_partial: Vec<u8>,
    rows_emitted: usize,
    max_record_bytes: usize,
}

impl DelimitedDecoder {
    pub fn new(format: InputFormat, max_record_bytes: usize) -> Self {
        assert!(matches!(
            format.family(),
            FormatFamily::SqlValues | FormatFamily::Csv | FormatFamily::Tsv
        ));
        Self {
            family: format.family(),
            csv: CsvState {
                at_field_start: true,
                ..CsvState::default()
            },
            values: ValuesState::default(),
            tsv_partial: Vec::new(),
            rows_emitted: 0,
            max_record_bytes,
        }
    }

    /** Reset record state before reusing the bound grammar for an independent capture. */
    pub(crate) fn reset(&mut self) {
        self.csv = CsvState {
            at_field_start: true,
            ..CsvState::default()
        };
        self.values = ValuesState::default();
        self.tsv_partial.clear();
        self.rows_emitted = 0;
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<InputRecord>> {
        self.push_limited(bytes, usize::MAX)
    }

    /** Stop before parsing any byte that follows the requested complete-record budget. */
    pub fn push_limited(&mut self, bytes: &[u8], limit: usize) -> Result<Vec<InputRecord>> {
        let rows = match self.family {
            FormatFamily::SqlValues => self.push_values(bytes, limit)?,
            FormatFamily::Csv => self.push_csv(bytes, limit)?,
            FormatFamily::Tsv => self.push_tsv(bytes, limit)?,
            _ => unreachable!("delimited decoder family was checked"),
        };
        self.rows_emitted += rows.len();
        Ok(rows)
    }

    pub fn finish(&mut self) -> Result<Vec<InputRecord>> {
        let rows = match self.family {
            FormatFamily::SqlValues => self.finish_values()?,
            FormatFamily::Csv => self.finish_csv()?,
            FormatFamily::Tsv => self.finish_tsv()?,
            _ => unreachable!("delimited decoder family was checked"),
        };
        self.rows_emitted += rows.len();
        Ok(rows)
    }

    fn push_csv(&mut self, bytes: &[u8], limit: usize) -> Result<Vec<InputRecord>> {
        let mut rows = Vec::new();
        if bytes.is_empty() || limit == 0 {
            return Ok(rows);
        }
        let mut index = 0usize;
        if self.csv.pending_cr {
            self.csv.pending_cr = false;
            if bytes[0] == b'\n' {
                self.check_size(self.csv.size + 1)?;
                index = 1;
            }
            rows.push(csv_record(&mut self.csv));
        }
        while index < bytes.len() {
            if rows.len() == limit {
                return Ok(rows);
            }
            let byte = bytes[index];
            self.csv.size += 1;
            self.check_size(self.csv.size)?;
            if self.csv.in_quotes {
                if self.csv.after_quote {
                    if byte == b'"' && !self.csv.after_quote_space {
                        self.csv.field.bytes.push(b'"');
                        self.csv.after_quote = false;
                        index += 1;
                        continue;
                    }
                    if matches!(byte, b' ' | b'\t') {
                        self.csv.after_quote_space = true;
                        index += 1;
                        continue;
                    }
                    self.csv.in_quotes = false;
                    self.csv.after_quote = false;
                    self.csv.after_quote_space = false;
                    if !matches!(byte, b',' | b'\n' | b'\r') {
                        return Err(format_error(
                            "unexpected character after a CSV closing quote",
                        ));
                    }
                } else if byte == b'"' {
                    self.csv.after_quote = true;
                    self.csv.after_quote_space = false;
                    index += 1;
                    continue;
                } else {
                    self.csv.field.bytes.push(byte);
                    index += 1;
                    continue;
                }
            }
            match byte {
                b'"' if self.csv.at_field_start => {
                    self.csv.field.quoted = true;
                    self.csv.in_quotes = true;
                    self.csv.at_field_start = false;
                }
                b',' => {
                    self.csv.fields.push(std::mem::take(&mut self.csv.field));
                    self.csv.at_field_start = true;
                }
                b'\n' | b'\r' => {
                    if byte == b'\r' && index + 1 == bytes.len() {
                        self.csv.pending_cr = true;
                        break;
                    }
                    let has_lf = byte == b'\r' && bytes.get(index + 1) == Some(&b'\n');
                    if has_lf {
                        self.check_size(self.csv.size + 1)?;
                        index += 1;
                    }
                    rows.push(csv_record(&mut self.csv));
                }
                _ => {
                    self.csv.field.bytes.push(byte);
                    self.csv.at_field_start = false;
                }
            }
            index += 1;
        }
        Ok(rows)
    }

    fn finish_csv(&mut self) -> Result<Vec<InputRecord>> {
        if self.csv.in_quotes && !self.csv.after_quote {
            return Err(format_error("unterminated CSV quoted field"));
        }
        self.csv.in_quotes = false;
        self.csv.after_quote = false;
        self.csv.after_quote_space = false;
        if self.csv.pending_cr {
            self.csv.pending_cr = false;
            return Ok(vec![csv_record(&mut self.csv)]);
        }
        if self.csv.fields.is_empty()
            && self.csv.field.bytes.is_empty()
            && !self.csv.field.quoted
            && self.csv.size == 0
        {
            return Ok(Vec::new());
        }
        Ok(vec![csv_record(&mut self.csv)])
    }

    fn push_tsv(&mut self, bytes: &[u8], limit: usize) -> Result<Vec<InputRecord>> {
        let mut rows = Vec::new();
        let mut start = 0usize;
        for (index, byte) in bytes.iter().enumerate() {
            if rows.len() == limit {
                return Ok(rows);
            }
            if *byte == b'\n' {
                self.tsv_partial.extend_from_slice(&bytes[start..index]);
                if self.tsv_partial.last() == Some(&b'\r') {
                    self.tsv_partial.pop();
                }
                self.check_size(self.tsv_partial.len())?;
                rows.push(tsv_record(&self.tsv_partial)?);
                self.tsv_partial.clear();
                start = index + 1;
            }
        }
        if rows.len() == limit {
            return Ok(rows);
        }
        self.tsv_partial.extend_from_slice(&bytes[start..]);
        self.check_size(self.tsv_partial.len())?;
        Ok(rows)
    }

    fn finish_tsv(&mut self) -> Result<Vec<InputRecord>> {
        if self.tsv_partial.is_empty() {
            return Ok(Vec::new());
        }
        let rows = vec![tsv_record(&self.tsv_partial)?];
        self.tsv_partial.clear();
        Ok(rows)
    }

    fn push_values(&mut self, bytes: &[u8], limit: usize) -> Result<Vec<InputRecord>> {
        let mut rows = Vec::new();
        for byte in bytes {
            if rows.len() == limit {
                return Ok(rows);
            }
            self.check_size(self.values.row.len() + 1)?;
            if self.values.line_comment {
                self.values.line_comment = *byte != b'\n';
                if self.values.depth != 0 {
                    self.values.row.push(*byte);
                    if !self.values.line_comment {
                        self.values.heredoc_scan_floor = self.values.row.len();
                    }
                }
                continue;
            }
            if self.values.block_comment != 0 {
                let prev = self.values.block_comment_prev;
                if self.values.depth != 0 {
                    self.values.row.push(*byte);
                }
                if prev == Some(b'/') && *byte == b'*' {
                    self.values.block_comment += 1;
                    self.values.block_comment_prev = None;
                } else if prev == Some(b'*') && *byte == b'/' {
                    self.values.block_comment -= 1;
                    self.values.block_comment_prev = None;
                    if self.values.block_comment == 0 && self.values.depth != 0 {
                        self.values.heredoc_scan_floor = self.values.row.len();
                    }
                } else {
                    self.values.block_comment_prev = Some(*byte);
                }
                continue;
            }
            if let Some(pending) = self.values.pending_outside_comment.take() {
                match (pending, *byte) {
                    (b'-', b'-') | (b'/', b'/') | (b'#', b'!' | b' ') => {
                        self.values.line_comment = true;
                        continue;
                    }
                    (b'/', b'*') => {
                        self.values.block_comment = 1;
                        self.values.block_comment_prev = None;
                        continue;
                    }
                    _ => return Err(format_error("expected a parenthesized VALUES row")),
                }
            }
            if self.values.depth == 0 {
                match *byte {
                    b'-' | b'/' | b'#' => {
                        self.values.pending_outside_comment = Some(*byte);
                    }
                    b'(' => {
                        self.values.depth = 1;
                        self.values.row.push(*byte);
                        self.values.prev_code_byte = Some(*byte);
                        self.values.heredoc_scan_floor = 0;
                    }
                    b' ' | b'\t' | b'\n' | b'\r' | 0x0c | b',' | b';' => {}
                    _ => return Err(format_error("expected a parenthesized VALUES row")),
                }
                continue;
            }
            if let Some(delimiter) = self.values.quote {
                self.values.row.push(*byte);
                if *byte == b'\\' {
                    self.values.quote_escape = !self.values.quote_escape;
                } else if self.values.quote_escape {
                    self.values.quote_escape = false;
                } else if *byte == delimiter {
                    if self.values.quote_doubled {
                        self.values.quote_doubled = false;
                    } else {
                        self.values.quote_doubled = true;
                        self.values.quote = None;
                        self.values.heredoc_scan_floor = self.values.row.len();
                    }
                } else {
                    self.values.quote_doubled = false;
                }
                continue;
            }
            if let Some((marker, body_start)) = &self.values.heredoc {
                self.values.row.push(*byte);
                if self.values.row.len() >= *body_start + marker.len()
                    && self.values.row.ends_with(marker)
                {
                    self.values.heredoc = None;
                    self.values.heredoc_scan_floor = self.values.row.len();
                }
                continue;
            }
            if *byte == b'$' {
                self.values.row.push(*byte);
                if let Some(marker) =
                    heredoc_marker(&self.values.row[self.values.heredoc_scan_floor..])
                {
                    let body_start = self.values.row.len();
                    self.values.heredoc = Some((marker, body_start));
                    self.values.prev_code_byte = None;
                } else {
                    self.values.prev_code_byte = Some(b'$');
                }
                continue;
            }
            match *byte {
                b'*' if self.values.prev_code_byte == Some(b'/') => {
                    self.values.block_comment = 1;
                    self.values.block_comment_prev = None;
                    self.values.prev_code_byte = None;
                    self.values.row.push(*byte);
                }
                b'-' | b'/'
                    if matches!(
                        (*byte, self.values.prev_code_byte),
                        (b'-', Some(b'-')) | (b'/', Some(b'/'))
                    ) =>
                {
                    self.values.line_comment = true;
                    self.values.prev_code_byte = None;
                    self.values.row.push(*byte);
                }
                b'!' | b' ' if self.values.prev_code_byte == Some(b'#') => {
                    self.values.line_comment = true;
                    self.values.prev_code_byte = None;
                    self.values.row.push(*byte);
                }
                b'\'' | b'"' | b'`' => {
                    self.values.quote = Some(*byte);
                    self.values.quote_doubled = false;
                    self.values.quote_escape = false;
                    self.values.prev_code_byte = None;
                    self.values.row.push(*byte);
                }
                b'(' => {
                    self.values.depth += 1;
                    self.values.row.push(*byte);
                    self.values.prev_code_byte = Some(*byte);
                }
                b')' if self.values.depth != 0 => {
                    self.values.depth -= 1;
                    self.values.row.push(*byte);
                    if self.values.depth == 0 {
                        let row = std::mem::take(&mut self.values.row);
                        self.values.prev_code_byte = None;
                        self.values.heredoc_scan_floor = 0;
                        rows.push(InputRecord::Text(
                            String::from_utf8(row)
                                .map_err(|_| format_error("VALUES is not valid UTF-8"))?,
                        ));
                    } else {
                        self.values.prev_code_byte = Some(*byte);
                    }
                }
                _ => {
                    if self.values.depth == 0
                        && !matches!(*byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0c | b',' | b';')
                    {
                        return Err(format_error("expected a parenthesized VALUES row"));
                    }
                    if self.values.depth != 0 {
                        self.values.row.push(*byte);
                        self.values.prev_code_byte = Some(*byte);
                    }
                }
            }
        }
        Ok(rows)
    }

    fn finish_values(&mut self) -> Result<Vec<InputRecord>> {
        if self.values.pending_outside_comment.is_some() {
            return Err(format_error("expected a parenthesized VALUES row"));
        }
        if self.values.quote.is_some()
            || self.values.block_comment != 0
            || self.values.depth != 0
            || self.values.heredoc.is_some()
        {
            return Err(format_error("unterminated VALUES row"));
        }
        if self.rows_emitted == 0 {
            return Err(format_error("expected a VALUES row"));
        }
        Ok(Vec::new())
    }

    fn check_size(&self, size: usize) -> Result<()> {
        if size > self.max_record_bytes {
            Err(format_error(
                "input record exceeds the configured size limit",
            ))
        } else {
            Ok(())
        }
    }
}

fn heredoc_marker(row: &[u8]) -> Option<Vec<u8>> {
    // `row` ends with the just-pushed `$`. Scan backwards across optional identifier tag bytes
    // to locate the matching opening `$` of `$$` or `$tag$`.
    let closing = row.len().checked_sub(1)?;
    if row[closing] != b'$' {
        return None;
    }
    let mut start = closing;
    while start > 0 && (row[start - 1].is_ascii_alphanumeric() || row[start - 1] == b'_') {
        start -= 1;
    }
    if start == 0 || row[start - 1] != b'$' {
        return None;
    }
    let opening = start - 1;
    // Reject tags starting with a digit (e.g. `$1$`) or an opening `$` attached to an identifier.
    if start < closing && row[start].is_ascii_digit() {
        return None;
    }
    if opening > 0 && (row[opening - 1].is_ascii_alphanumeric() || row[opening - 1] == b'_') {
        return None;
    }
    Some(row[opening..].to_vec())
}

fn csv_record(state: &mut CsvState) -> InputRecord {
    state.fields.push(std::mem::take(&mut state.field));
    let fields = std::mem::take(&mut state.fields)
        .into_iter()
        .map(|mut field| {
            let text = crate::input::trim_ascii(&field.bytes);
            field.null = !field.quoted
                && (text.is_empty() || text.eq_ignore_ascii_case(b"NULL") || text == b"\\N");
            field
        })
        .collect();
    state.at_field_start = true;
    state.size = 0;
    InputRecord::Fields(fields)
}

fn tsv_record(line: &[u8]) -> Result<InputRecord> {
    Ok(InputRecord::Fields(
        line.split(|byte| *byte == b'\t')
            .map(escaped_field)
            .collect(),
    ))
}

/** Decode one complete TSV field without treating tabs as delimiters. */
pub(crate) fn escaped_field(field: &[u8]) -> InputField {
    let text = crate::input::trim_ascii(field);
    let null = text.is_empty() || text == b"\\N" || text.eq_ignore_ascii_case(b"NULL");
    let mut decoded = Vec::new();
    let mut index = 0usize;
    while index < field.len() {
        if field[index] == b'\\' && index + 1 < field.len() {
            if field[index + 1] == b'x'
                && field.get(index + 2).is_some_and(u8::is_ascii_hexdigit)
                && field.get(index + 3).is_some_and(u8::is_ascii_hexdigit)
            {
                decoded.push(hex(field[index + 2]) * 16 + hex(field[index + 3]));
                index += 4;
                continue;
            }
            let byte = match field[index + 1] {
                b'a' => 7,
                b'b' => 8,
                b'e' => 27,
                b'f' => 12,
                b't' => b'\t',
                b'n' => b'\n',
                b'r' => b'\r',
                b'v' => 11,
                b'0' => 0,
                b'\'' | b'"' | b'`' | b'\\' | b'/' | b'=' => field[index + 1],
                other => {
                    decoded.push(b'\\');
                    other
                }
            };
            decoded.push(byte);
            index += 2;
        } else {
            decoded.push(field[index]);
            index += 1;
        }
    }
    InputField {
        bytes: decoded,
        quoted: false,
        null,
    }
}

fn hex(byte: u8) -> u8 {
    match byte {
        b'0'..=b'9' => byte - b'0',
        b'a'..=b'f' => byte - b'a' + 10,
        b'A'..=b'F' => byte - b'A' + 10,
        _ => 0,
    }
}

fn format_error(message: &str) -> Error {
    Error::new(ErrorCode::FormatError, message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::InputConfig;

    fn decode(family: FormatFamily, chunks: &[&[u8]]) -> Result<Vec<InputRecord>> {
        let format = match family {
            FormatFamily::SqlValues => InputFormat::resolve("sql_values"),
            FormatFamily::Csv => InputFormat::resolve("csv"),
            FormatFamily::Tsv => InputFormat::resolve("tsv"),
            _ => unreachable!(),
        }?;
        let mut decoder = DelimitedDecoder::new(format, InputConfig::default().max_record_bytes);
        let mut records = Vec::new();
        for chunk in chunks {
            records.extend(decoder.push(chunk)?);
        }
        records.extend(decoder.finish()?);
        Ok(records)
    }

    #[test]
    fn csv_every_split_and_one_byte_chunks_match() {
        let data = b"1,\"a;b\",\"x\"\"y\"\"\",,\"line\nbreak\"\r\n2,NULL,\\N,\"\",text\n";
        let expected = decode(FormatFamily::Csv, &[data]).unwrap();
        for split in 0..=data.len() {
            assert_eq!(
                decode(FormatFamily::Csv, &[&data[..split], &data[split..]]).unwrap(),
                expected,
                "split {split}"
            );
        }
        let chunks = data.iter().map(std::slice::from_ref).collect::<Vec<_>>();
        assert_eq!(decode(FormatFamily::Csv, &chunks).unwrap(), expected);
        let InputRecord::Fields(first) = &expected[0] else {
            panic!("fields")
        };
        assert_eq!(first[1].bytes, b"a;b");
        assert_eq!(first[2].bytes, b"x\"y\"");
        assert!(first[3].null);
        assert_eq!(first[4].bytes, b"line\nbreak");
    }

    #[test]
    fn quoted_arrays_survive_every_split() {
        let data = b"1,\"[1,2]\" \n";
        let expected = decode(FormatFamily::Csv, &[data]).unwrap();
        for split in 0..=data.len() {
            assert_eq!(
                decode(FormatFamily::Csv, &[&data[..split], &data[split..]]).unwrap(),
                expected
            );
        }
        let InputRecord::Fields(fields) = &expected[0] else {
            panic!("fields")
        };
        assert_eq!(fields[1].bytes, b"[1,2]");
    }

    #[test]
    fn csv_rejects_bad_quotes_and_trailing_text() {
        for data in [
            b"\"unterminated".as_slice(),
            b"\"a\"x\n",
            b"\"a\" \"b\"\n",
            b"1,\"a".as_slice(),
        ] {
            assert_eq!(
                decode(FormatFamily::Csv, &[data]).unwrap_err().error_code(),
                ErrorCode::FormatError
            );
        }
    }

    #[test]
    fn csv_accepts_a_closing_quote_at_eof() {
        let rows = decode(FormatFamily::Csv, &[b"\"value\""]).unwrap();
        let InputRecord::Fields(fields) = &rows[0] else {
            panic!("fields")
        };
        assert_eq!(fields[0].bytes, b"value");
    }

    #[test]
    fn tsv_decodes_escapes_null_and_every_split() {
        let data = b"1\ta\\tb\t\\N\n2\tsecond\tvalue\n";
        let expected = decode(FormatFamily::Tsv, &[data]).unwrap();
        for split in 0..=data.len() {
            assert_eq!(
                decode(FormatFamily::Tsv, &[&data[..split], &data[split..]]).unwrap(),
                expected
            );
        }
        let InputRecord::Fields(first) = &expected[0] else {
            panic!("fields")
        };
        assert_eq!(first[1].bytes, b"a\tb");
        assert!(first[2].null);
    }

    #[test]
    fn values_rows_split_only_at_outer_parentheses() {
        let rows = decode(
            FormatFamily::SqlValues,
            &[
                b"(1, 'a;b'), (2, concat('x',",
                b"'y')), (3, $tag$(z)$tag$);",
            ],
        )
        .unwrap();
        assert_eq!(
            rows,
            [
                InputRecord::Text("(1, 'a;b')".into()),
                InputRecord::Text("(2, concat('x','y'))".into()),
                InputRecord::Text("(3, $tag$(z)$tag$)".into()),
            ]
        );
    }

    #[test]
    fn csv_crlf_at_eof_and_empty_chunks_do_not_emit_phantom_rows() {
        let data = b"1,2\r\n3,4\r\n";
        let rows = decode(FormatFamily::Csv, &[data]).unwrap();
        assert_eq!(rows.len(), 2);
        for split in 0..=data.len() {
            assert_eq!(
                decode(FormatFamily::Csv, &[&data[..split], b"", &data[split..]]).unwrap(),
                rows,
                "split {split}"
            );
        }
    }

    #[test]
    fn values_block_and_hash_comments_ignore_parentheses() {
        let rows = decode(
            FormatFamily::SqlValues,
            &[b"(1 /* ) /* nested ) */ */, 2), (3 # )\n, 4)"],
        )
        .unwrap();
        assert_eq!(
            rows,
            [
                InputRecord::Text("(1 /* ) /* nested ) */ */, 2)".into()),
                InputRecord::Text("(3 # )\n, 4)".into()),
            ]
        );
        // `/*/` must not prematurely close the block comment.
        assert_eq!(
            decode(FormatFamily::SqlValues, &[b"(1 /*/ ) */)"]).unwrap(),
            [InputRecord::Text("(1 /*/ ) */)".into())]
        );
    }

    #[test]
    fn values_heredoc_closing_never_overlaps_opening_delimiter() {
        let data = b"(1, $$$$), (2, $$$100$$), (3, $$$(x)$$), (4, $a$a$a$)";
        let expected = [
            InputRecord::Text("(1, $$$$)".into()),
            InputRecord::Text("(2, $$$100$$)".into()),
            InputRecord::Text("(3, $$$(x)$$)".into()),
            InputRecord::Text("(4, $a$a$a$)".into()),
        ];
        assert_eq!(decode(FormatFamily::SqlValues, &[data]).unwrap(), expected);
        let one_byte_chunks = data.iter().map(std::slice::from_ref).collect::<Vec<_>>();
        assert_eq!(
            decode(FormatFamily::SqlValues, &one_byte_chunks).unwrap(),
            expected
        );
    }

    #[test]
    fn values_block_comment_close_does_not_combine_with_following_slash_or_star() {
        let data = b"(1/*a*//*b*/, 2), (3/*c*/*4), (5/*d*//6)";
        let expected = [
            InputRecord::Text("(1/*a*//*b*/, 2)".into()),
            InputRecord::Text("(3/*c*/*4)".into()),
            InputRecord::Text("(5/*d*//6)".into()),
        ];
        assert_eq!(decode(FormatFamily::SqlValues, &[data]).unwrap(), expected);
        let one_byte_chunks = data.iter().map(std::slice::from_ref).collect::<Vec<_>>();
        assert_eq!(
            decode(FormatFamily::SqlValues, &one_byte_chunks).unwrap(),
            expected
        );
    }

    #[test]
    fn record_limit_is_enforced_incrementally() {
        for (format, payload) in [("csv", b"abcd".as_slice()), ("tsv", b"abcd\n")] {
            let format = InputFormat::resolve(format).unwrap();
            let mut decoder = DelimitedDecoder::new(format, 3);
            let error = decoder.push(payload).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::FormatError);
        }
    }
}
