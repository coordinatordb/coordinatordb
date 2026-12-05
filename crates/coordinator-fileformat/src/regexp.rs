/*! Full-line regular-expression records with typed capture decoding. */

use coordinator_types::{Error, ErrorCode, JsonNode, Regex, Result, Row, Value};

use crate::delimited::DelimitedDecoder;
use crate::format::InputFormat;
use crate::input::{FieldDecoder, InputConfig, InputRecord, InputSchema};
use crate::options::{FormatOptions, RegexpValueFormat};

/** Compiled pattern, reusable capture decoders, and per-source line state for Regexp input. */
pub struct State {
    regex: Regex,
    escaping: RegexpValueFormat,
    skip_unmatched: bool,
    decoders: Vec<FieldDecoder>,
    csv: Option<DelimitedDecoder>,
    line: usize,
}

impl State {
    pub fn new(schema: &InputSchema, options: &FormatOptions) -> Result<Self> {
        if options.regexp_pattern.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Regexp requires a non-empty regexp_pattern setting",
            ));
        }
        let regex = Regex::new(&options.regexp_pattern).map_err(|error| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Cannot compile regexp_pattern: {error}"),
            )
        })?;
        if regex.capture_count() != schema.len() {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                format!(
                    "Regexp has {} captures, but the structure has {} columns",
                    regex.capture_count(),
                    schema.len()
                ),
            ));
        }
        let decoders = schema
            .iter()
            .map(|column| FieldDecoder::new(&column.data_type))
            .collect::<Result<Vec<_>>>()?;
        let csv = (options.regexp_value_format == RegexpValueFormat::Csv)
            .then(|| {
                InputFormat::resolve("csv").map(|format| {
                    DelimitedDecoder::new(format, InputConfig::default().max_record_bytes)
                })
            })
            .transpose()?;
        Ok(Self {
            regex,
            escaping: options.regexp_value_format,
            skip_unmatched: options.regexp_skip_unmatched_lines,
            decoders,
            csv,
            line: 0,
        })
    }

    /** Decode one LF/CRLF-framed line, or return `None` for a skipped unmatched line. */
    pub fn decode_line(&mut self, line: &[u8], schema: &InputSchema) -> Result<Option<Row>> {
        self.line += 1;
        let number = self.line;
        let text = std::str::from_utf8(line).map_err(|_| {
            Error::new(
                ErrorCode::IncorrectData,
                format!("Regexp line {number} is not valid UTF-8"),
            )
        })?;
        let Some(found) = self.regex.find_full(text) else {
            if self.skip_unmatched {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::IncorrectData,
                format!("Regexp line {number} does not match regexp_pattern"),
            ));
        };
        let mut row = Vec::with_capacity(schema.len());
        for (index, column) in schema.iter().enumerate() {
            let capture = found
                .group(index + 1)
                .map_or(&[][..], |(start, end)| &line[start..end]);
            let value = self
                .decode_capture(index, capture, column)
                .map_err(|error| {
                    error.with_context(format_args!(
                        "while reading Regexp line {number}, column {}",
                        column.name
                    ))
                })?;
            row.push(value);
        }
        Ok(Some(row))
    }

    fn decode_capture(
        &mut self,
        index: usize,
        capture: &[u8],
        column: &crate::input::InputColumn,
    ) -> Result<Value> {
        let decoder = &self.decoders[index];
        match self.escaping {
            RegexpValueFormat::Raw => decoder.decode(&crate::input::InputField {
                bytes: capture.to_vec(),
                quoted: false,
                null: capture == b"\\N",
            }),
            RegexpValueFormat::Escaped => decoder.decode(&crate::delimited::escaped_field(capture)),
            RegexpValueFormat::Csv => {
                let decoder_csv = self.csv.as_mut().expect("CSV decoder was bound");
                decoder_csv.reset();
                let mut bytes = Vec::with_capacity(capture.len() + 1);
                bytes.extend_from_slice(capture);
                bytes.push(b'\n');
                let mut records = decoder_csv.push(&bytes)?;
                records.extend(decoder_csv.finish()?);
                let [InputRecord::Fields(fields)] = records.as_slice() else {
                    return Err(Error::new(
                        ErrorCode::IncorrectData,
                        "CSV Regexp capture is not exactly one record",
                    ));
                };
                let [field] = fields.as_slice() else {
                    return Err(Error::new(
                        ErrorCode::IncorrectData,
                        "CSV Regexp capture is not exactly one field",
                    ));
                };
                decoder.decode(field)
            }
            RegexpValueFormat::Json => {
                let node = coordinator_types::parse_json(capture).map_err(|_| {
                    Error::new(ErrorCode::IncorrectData, "Cannot parse JSON Regexp capture")
                })?;
                match node {
                    JsonNode::Null if column.data_type.is_nullable_or_lc_nullable() => {
                        Ok(Value::Null)
                    }
                    JsonNode::Null => Ok(column.data_type.default_value()),
                    _ => coordinator_types::extract_json(&column.data_type, &node),
                }
            }
            RegexpValueFormat::Quoted => {
                coordinator_types::read_quoted_checked(&column.data_type, capture)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::InputColumn;
    use coordinator_types::DataType;

    fn decode(escaping: RegexpValueFormat, capture: &str, data_type: DataType) -> Result<Value> {
        let schema = vec![InputColumn::new("value", data_type)];
        let options = FormatOptions {
            regexp_pattern: "(.*)".into(),
            regexp_value_format: escaping,
            ..FormatOptions::default()
        };
        let mut state = State::new(&schema, &options).unwrap();
        Ok(state
            .decode_line(capture.as_bytes(), &schema)?
            .unwrap()
            .remove(0))
    }

    #[test]
    fn every_escaping_mode_reads_a_typed_capture() {
        assert_eq!(
            decode(RegexpValueFormat::Raw, "42", DataType::UInt8).unwrap(),
            Value::UInt64(42)
        );
        assert_eq!(
            decode(RegexpValueFormat::Escaped, "a\\tb", DataType::String).unwrap(),
            Value::string("a\tb")
        );
        assert_eq!(
            decode(RegexpValueFormat::Csv, "\"a,b\"", DataType::String).unwrap(),
            Value::string("a,b")
        );
        assert_eq!(
            decode(RegexpValueFormat::Json, "\"a\\nb\"", DataType::String).unwrap(),
            Value::string("a\nb")
        );
        assert_eq!(
            decode(RegexpValueFormat::Quoted, "'a\\'b'", DataType::String).unwrap(),
            Value::string("a'b")
        );
    }

    #[test]
    fn unmatched_crlf_empty_and_invalid_lines_follow_the_contract() {
        let schema = vec![
            InputColumn::new("id", DataType::UInt8),
            InputColumn::new("text", DataType::String),
        ];
        let options = FormatOptions {
            regexp_pattern: "id: (\\d+), text: (.*)".into(),
            regexp_skip_unmatched_lines: true,
            ..FormatOptions::default()
        };
        let mut state = State::new(&schema, &options).unwrap();
        assert!(state.decode_line(b"ignored\r", &schema).unwrap().is_none());
        assert_eq!(
            state.decode_line(b"id: 7, text: ", &schema).unwrap(),
            Some(vec![Value::UInt64(7), Value::string("")])
        );
        let error = state.decode_line(&[0xff], &schema).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
        assert!(error.message().contains("line 3"));
    }

    #[test]
    fn capture_count_and_full_match_are_validated() {
        let schema = vec![InputColumn::new("id", DataType::UInt8)];
        let error = State::new(
            &schema,
            &FormatOptions {
                regexp_pattern: "(a)(b)".into(),
                ..FormatOptions::default()
            },
        )
        .err()
        .unwrap();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);

        let mut state = State::new(
            &schema,
            &FormatOptions {
                regexp_pattern: "(\\d+)".into(),
                ..FormatOptions::default()
            },
        )
        .unwrap();
        let error = state.decode_line(b"x1x", &schema).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IncorrectData);
    }

    #[test]
    fn full_match_tries_later_alternatives() {
        let schema = vec![InputColumn::new("text", DataType::String)];
        let mut state = State::new(
            &schema,
            &FormatOptions {
                regexp_pattern: "(a|ab)".into(),
                ..FormatOptions::default()
            },
        )
        .unwrap();
        assert_eq!(
            state.decode_line(b"ab", &schema).unwrap(),
            Some(vec![Value::string("ab")])
        );
        for line in [b"xab".as_slice(), b"abx".as_slice()] {
            assert_eq!(
                state.decode_line(line, &schema).unwrap_err().error_code(),
                ErrorCode::IncorrectData
            );
        }
    }
}
