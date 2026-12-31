/*! Native brace formatting and C-style printf formatting over typed arguments. */
use crate::builtin::{Body, Call, body, scalar_with};
use crate::signature::{illegal_argument, is_native_number, is_string};
use crate::value_text::text_of;
use coordinator_types::{ArgType, DataType, Error, ErrorCode, FunctionDefaults, Result, Value};
use std::ffi::{c_char, c_int};

const MAX_FIELD: usize = 1_000_000_000;
unsafe extern "C" {
    fn snprintf(buffer: *mut c_char, size: usize, format: *const c_char, ...) -> c_int;
}

pub(super) fn scalar() -> std::sync::Arc<dyn coordinator_expr::ScalarFunction> {
    scalar_with(defaults, build)
}
fn defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::String)
}

fn build(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !is_string(&args[0]) {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    }
    let printf = call.name.as_ref() == "printf";
    for (index, ty) in args.iter().enumerate().skip(1) {
        if printf && !is_native_number(ty) && !is_string(ty) {
            return Err(illegal_argument(&call.name, index, ty));
        }
    }
    let types = args.to_vec();
    let constant = call
        .constant(0)
        .and_then(Value::as_bytes)
        .map(|text| compile(text, printf, args.len()))
        .transpose()?;
    if let Some(program) = &constant {
        program.check(&types)?;
    }
    Ok((
        body(move |values| {
            let dynamic;
            let program = match &constant {
                Some(program) => program,
                None => {
                    dynamic = compile(
                        values[0].as_bytes().unwrap_or_default(),
                        printf,
                        types.len(),
                    )?;
                    dynamic.check(&types)?;
                    &dynamic
                }
            };
            program
                .render(&types, values)
                .map(|out| Value::String(out.into()))
        }),
        DataType::String,
    ))
}

#[derive(Debug)]
enum Piece {
    Literal(Vec<u8>),
    Brace(usize),
    Print {
        flags: String,
        width: Field,
        precision: Option<Field>,
        kind: u8,
        argument: usize,
        narrow: u8,
        c_format: Vec<u8>,
    },
}
#[derive(Debug)]
enum Field {
    Literal(usize),
    Unsupported,
}
#[derive(Debug)]
struct Program {
    pieces: Vec<Piece>,
    printf: bool,
    arguments: usize,
}
fn bad(message: &str) -> Error {
    Error::new(ErrorCode::InvalidArgument, message.to_string())
}
fn too_long() -> Error {
    Error::new(
        ErrorCode::StringTooLong,
        "Formatted string exceeds the maximum field size",
    )
}

/** Parse a format once when constant, retaining literal bytes and typed conversion fields. */
fn compile(text: &[u8], printf: bool, arity: usize) -> Result<Program> {
    if printf {
        let mut at = 0;
        let mut arguments = 1;
        while at < text.len() {
            if text[at] == b'%' {
                if text.get(at + 1) == Some(&b'%') {
                    at += 2;
                    continue;
                }
                arguments += 1;
            }
            at += 1;
        }
        if arguments != arity {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                "Number of arguments does not match printf format",
            ));
        }
    }
    let mut pieces = Vec::new();
    let mut literal = Vec::new();
    let mut at = 0;
    let mut next = 1;
    let mut numbering = None;
    while at < text.len() {
        let opening = if printf { b'%' } else { b'{' };
        let byte = text[at];
        if byte != opening {
            if !printf && byte == b'}' {
                if text.get(at + 1) != Some(&b'}') {
                    return Err(bad("Unmatched closing brace in format"));
                }
                at += 1;
            }
            literal.push(byte);
            at += 1;
            continue;
        }
        if text.get(at + 1) == Some(&opening) {
            literal.push(opening);
            at += 2;
            continue;
        }
        if !literal.is_empty() {
            pieces.push(Piece::Literal(std::mem::take(&mut literal)));
        }
        at += 1;
        if !printf {
            let start = at;
            while text.get(at).is_some_and(u8::is_ascii_digit) {
                at += 1;
            }
            if text.get(at) != Some(&b'}') {
                return Err(bad("Not a number in curly braces in format"));
            }
            let automatic = at == start;
            if numbering.is_some_and(|previous| previous != automatic) {
                return Err(bad("Cannot mix automatic and manual format numbering"));
            }
            numbering = Some(automatic);
            if text.get(at + 1) == Some(&b'}') {
                return Err(bad("Not a number in curly braces in format"));
            }
            let argument = if automatic {
                let index = next;
                next += 1;
                index
            } else {
                decimal(&text[start..at])?
                    .checked_add(1)
                    .ok_or_else(too_long)?
            };
            pieces.push(Piece::Brace(argument));
            at += 1;
            continue;
        }
        // The engine renders each conversion with one argument, so only local index 1 exists.
        let positional = at;
        while text.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        if text.get(at) == Some(&b'$') {
            if &text[positional..at] != b"1" {
                return Err(bad("Printf argument index is out of range"));
            }
            at += 1;
        } else {
            at = positional;
        }
        let start = at;
        while text.get(at).is_some_and(|b| b"-+ #0".contains(b)) {
            at += 1;
        }
        let flags = String::from_utf8(text[start..at].to_vec()).expect("ASCII flags");
        let width = field(text, &mut at)?;
        let precision = if text.get(at) == Some(&b'.') {
            at += 1;
            Some(field(text, &mut at)?)
        } else {
            None
        };
        let length_start = at;
        while text.get(at).is_some_and(|b| b"hljztL".contains(b)) {
            at += 1;
        }
        let narrow = match &text[length_start..at] {
            b"hh" => 8,
            b"h" => 16,
            b"" | b"l" | b"ll" | b"j" | b"z" | b"t" | b"L" => 64,
            _ => return Err(bad("Invalid printf length modifier")),
        };
        let kind = *text
            .get(at)
            .ok_or_else(|| bad("Incomplete printf format specifier"))?;
        if !b"diuoxXfFeEgGaAcs".contains(&kind) {
            return Err(bad("Invalid printf format specifier"));
        }
        let argument = next;
        next += 1;
        let mut c_format = format!("%{flags}");
        if let Field::Literal(width) = width
            && width != 0
        {
            c_format.push_str(&width.to_string());
        }
        if let Some(Field::Literal(precision)) = precision {
            c_format.push('.');
            c_format.push_str(&precision.to_string());
        }
        if b"diuoxX".contains(&kind) {
            c_format.push_str("ll");
        }
        c_format.push(kind as char);
        c_format.push('\0');
        pieces.push(Piece::Print {
            flags,
            width,
            precision,
            kind,
            argument,
            narrow,
            c_format: c_format.into_bytes(),
        });
        at += 1;
    }
    if !literal.is_empty() {
        pieces.push(Piece::Literal(literal));
    }
    Ok(Program {
        pieces,
        printf,
        arguments: next,
    })
}
fn decimal(text: &[u8]) -> Result<usize> {
    let mut value = 0usize;
    for &digit in text {
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add((digit - b'0') as usize))
            .ok_or_else(too_long)?;
    }
    if value >= MAX_FIELD {
        return Err(too_long());
    }
    Ok(value)
}
fn field(text: &[u8], at: &mut usize) -> Result<Field> {
    if text.get(*at) == Some(&b'*') {
        *at += 1;
        return Ok(Field::Unsupported);
    }
    let start = *at;
    while text.get(*at).is_some_and(u8::is_ascii_digit) {
        *at += 1;
    }
    Ok(Field::Literal(decimal(&text[start..*at])?))
}
fn number(value: &Value) -> i64 {
    match value {
        Value::Int64(v) => *v,
        Value::UInt64(v) => *v as i64,
        Value::Float64(v) => *v as i64,
        _ => 0,
    }
}
fn float(value: &Value) -> f64 {
    match value {
        Value::Int64(v) => *v as f64,
        Value::UInt64(v) => *v as f64,
        Value::Float64(v) => *v,
        _ => 0.0,
    }
}
impl Field {
    fn value(&self, _values: &[Value]) -> Result<i64> {
        let value = match self {
            Self::Literal(v) => *v as i64,
            Self::Unsupported => {
                return Err(bad(
                    "Printf width and precision arguments are not supported",
                ));
            }
        };
        if value.unsigned_abs() >= MAX_FIELD as u64 {
            return Err(too_long());
        }
        Ok(value)
    }
}
impl Program {
    fn check(&self, types: &[DataType]) -> Result<()> {
        if self.printf && self.arguments != types.len() {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                "Number of arguments does not match printf format",
            ));
        }
        for piece in &self.pieces {
            match piece {
                Piece::Brace(index) if *index >= types.len() => {
                    return Err(bad(
                        "Not enough arguments to fill the placeholders in the format string",
                    ));
                }
                Piece::Print {
                    kind,
                    argument,
                    width,
                    precision,
                    ..
                } => {
                    for field in [Some(width), precision.as_ref()].into_iter().flatten() {
                        if matches!(field, Field::Unsupported) {
                            return Err(bad(
                                "Printf width and precision arguments are not supported",
                            ));
                        }
                    }
                    let string = is_string(&types[*argument]);
                    if (string && *kind != b's')
                        || (!string
                            && (*kind == b's'
                                || b"fFeEgGaA".contains(kind) != types[*argument].is_float()))
                    {
                        return Err(bad(
                            "Printf format specifier does not match the argument type",
                        ));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
    fn render(&self, types: &[DataType], values: &[Value]) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        for piece in &self.pieces {
            match piece {
                Piece::Literal(text) => {
                    let end = out.len().checked_add(text.len()).ok_or_else(too_long)?;
                    if end >= MAX_FIELD {
                        return Err(too_long());
                    }
                    out.extend_from_slice(text);
                }
                Piece::Brace(index) => {
                    let text = text_of(&types[*index], &values[*index]);
                    let end = out.len().checked_add(text.len()).ok_or_else(too_long)?;
                    if end >= MAX_FIELD {
                        return Err(too_long());
                    }
                    out.extend_from_slice(&text);
                }
                Piece::Print {
                    flags,
                    width,
                    precision,
                    kind,
                    argument,
                    narrow,
                    c_format,
                } => {
                    let width = width.value(values)?;
                    let precision = precision
                        .as_ref()
                        .map(|p| p.value(values))
                        .transpose()?
                        .filter(|p| *p >= 0);
                    if *kind == b's' {
                        let bytes = values[*argument].as_bytes().unwrap_or_default();
                        let bytes = &bytes
                            [..precision.map_or(bytes.len(), |p| (p as usize).min(bytes.len()))];
                        let padding = (width.unsigned_abs() as usize).saturating_sub(bytes.len());
                        let end = out
                            .len()
                            .checked_add(bytes.len())
                            .and_then(|len| len.checked_add(padding))
                            .ok_or_else(too_long)?;
                        if end >= MAX_FIELD {
                            return Err(too_long());
                        }
                        out.try_reserve(bytes.len() + padding).map_err(|_| {
                            Error::new(
                                ErrorCode::QueryMemoryLimitExceeded,
                                "Cannot allocate printf output buffer",
                            )
                        })?;
                        let left = width < 0 || flags.contains('-');
                        if !left {
                            out.resize(out.len() + padding, b' ');
                        }
                        out.extend_from_slice(bytes);
                        if left {
                            out.resize(out.len() + padding, b' ');
                        }
                        continue;
                    }
                    let source = &values[*argument];
                    // Each generated format contains one validated conversion whose C argument
                    // type is selected here. snprintf first measures, then writes that same value.
                    macro_rules! render {
                        ($value:expr) => {{
                            let value = $value;
                            // SAFETY: `c_format` is a NUL-terminated format string with one
                            // validated conversion specifier matching `value`'s C type; passing a
                            // null buffer with size 0 measures the required output length only.
                            let length = unsafe {
                                snprintf(std::ptr::null_mut(), 0, c_format.as_ptr().cast(), value)
                            };
                            if length < 0 {
                                return Err(bad("Cannot format printf argument"));
                            }
                            let start = out.len();
                            let end = start.checked_add(length as usize).ok_or_else(too_long)?;
                            if end >= MAX_FIELD {
                                return Err(too_long());
                            }
                            out.try_reserve(length as usize + 1).map_err(|_| {
                                Error::new(
                                    ErrorCode::QueryMemoryLimitExceeded,
                                    "Cannot allocate printf output buffer",
                                )
                            })?;
                            out.resize(end + 1, 0);
                            // SAFETY: `out[start..]` has length `length + 1`, sufficient for the
                            // formatted output plus trailing NUL, and `c_format` matches `value`.
                            unsafe {
                                snprintf(
                                    out[start..].as_mut_ptr().cast(),
                                    length as usize + 1,
                                    c_format.as_ptr().cast(),
                                    value,
                                );
                            }
                            out.truncate(end);
                        }};
                    }
                    if b"fFeEgGaA".contains(kind) {
                        render!(float(source));
                    } else if *kind == b'c' {
                        render!(number(source) as c_int);
                    } else if b"uoxX".contains(kind) {
                        let value = match narrow {
                            8 => number(source) as u8 as u64,
                            16 => number(source) as u16 as u64,
                            _ => number(source) as u64,
                        };
                        render!(value);
                    } else {
                        let value = match narrow {
                            8 => number(source) as i8 as i64,
                            16 => number(source) as i16 as i64,
                            _ => number(source),
                        };
                        render!(value);
                    }
                }
            }
            if out.len() >= MAX_FIELD {
                return Err(too_long());
            }
        }
        Ok(out)
    }
}
