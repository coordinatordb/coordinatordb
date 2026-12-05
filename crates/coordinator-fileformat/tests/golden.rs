/*!
 * The binary encodings checked against the reference engine (26.8) itself.
 *
 * Each `tests/golden/NAME.tsv` holds the reference's answers to the cases in `NAME.cases`,
 * written by `tests/golden/gen.sh` from the reference server (cargo never runs it):
 *
 * - `types` — the binary encoding of a type, which [`write_type`] must write and
 *   [`read_type`] must read back to the type;
 * - `values` — a value as text and its `RowBinary` bytes: the text read and cast to the
 *   case's type must encode to the bytes by [`write_value`], and [`read_value`] must
 *   decode the bytes to the same value.
 *
 * The zones the cases name are read from `coordinator-types`' `tests/tzdata`, the copy
 * of the reference's tzdata its own golden tests use.
 */

use std::path::Path;
use std::sync::Once;

use coordinator_fileformat::type_codec::{read_type, write_type};
use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_types::{CastMode, Caster, DataType, Result, Value, read_text};

/** Point the zone registry at the fixture zones before any test of this binary reads a zone. */
fn use_fixture_zones() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../coordinator-types/tests/tzdata");
        // SAFETY: every test of this binary calls this before touching the environment
        // or a zone, and `Once` makes the others wait until it returns, so no thread
        // reads the environment while it is written.
        unsafe { std::env::set_var("TZDIR", dir) };
    });
}

/** The cases of a golden file: the line number and the tab-separated fields of each line. */
fn cases(tsv: &'static str) -> impl Iterator<Item = (usize, Vec<&'static str>)> {
    tsv.lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty())
        .map(|(i, line)| (i + 1, line.split('\t').collect()))
}

/** A field of the reference's TabSeparated output: `\n`, `\t`, `\\`, `\'`, ... back to their bytes. */
fn unescape(field: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(field.len());
    let mut bytes = field.bytes();
    while let Some(b) = bytes.next() {
        if b != b'\\' {
            out.push(b);
            continue;
        }
        match bytes.next() {
            Some(b'n') => out.push(b'\n'),
            Some(b't') => out.push(b'\t'),
            Some(b'r') => out.push(b'\r'),
            Some(b'0') => out.push(0),
            Some(b'b') => out.push(8),
            Some(b'f') => out.push(12),
            Some(b'a') => out.push(7),
            Some(b'v') => out.push(11),
            // TabSeparated keeps the backslash of an escape inside a quoted element.
            Some(other) => out.extend_from_slice(&[b'\\', other]),
            None => out.push(b'\\'),
        }
    }
    out
}

/** The bytes of a hex string in either case; a case with an error has none. */
fn hex(line: usize, text: &str) -> Vec<u8> {
    assert!(
        !text.starts_with('!'),
        "line {line}: the reference rejected the case: {text}"
    );
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("a hex digit pair"))
        .collect()
}

fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

/** Whether `ty` is or holds a type `matches` accepts. */
fn holds(ty: &DataType, matches: impl Fn(&DataType) -> bool) -> bool {
    let mut found = matches(ty);
    ty.for_each_child(&mut |t| found |= matches(t));
    found
}

/** Whether `ty` is or holds a `JSON`, whose text this engine does not read yet. */
fn holds_json(ty: &DataType) -> bool {
    holds(ty, |t| matches!(t, DataType::Json(_)))
}

/** Panic with every failure of a golden file, or return when there is none. */
fn report(failures: Vec<String>, total: usize) {
    assert!(
        failures.is_empty(),
        "{} of {total} cases differ from the reference:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn types_encode_as_in_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/types.tsv")) {
        total += 1;
        let (t, want) = (ty(fields[0]), hex(line, fields[1]));
        let mut got = Vec::new();
        write_type(&t, &mut got);
        // The engine writes a JSON type's typed paths in the order of its hash map, which
        // this engine does not reproduce: such a type is checked by reading alone.
        let any_order = holds(
            &t,
            |t| matches!(t, DataType::Json(def) if def.typed_paths.len() > 1),
        );
        if got != want && !any_order {
            failures.push(format!(
                "types.tsv:{line}: {t} encodes as {got:02x?}, the reference writes {want:02x?}"
            ));
        }
        let mut input = &want[..];
        match read_type(&mut input) {
            Ok(read) if read == t && input.is_empty() => {}
            Ok(read) => failures.push(format!(
                "types.tsv:{line}: the bytes of {t} read as {read}, {} left",
                input.len()
            )),
            Err(e) => failures.push(format!(
                "types.tsv:{line}: the bytes of {t} do not read: {}",
                e.message()
            )),
        }
    }
    report(failures, total);
}

#[test]
fn values_encode_as_in_reference() {
    use_fixture_zones();
    let mut failures = Vec::new();
    let mut total = 0;
    for (line, fields) in cases(include_str!("golden/values.tsv")) {
        total += 1;
        let (chain, text, want) = (fields[0], unescape(fields[2]), hex(line, fields[3]));
        let first = DataType::array(ty(chain.split('>').next().expect("a type")));
        let last = ty(chain.rsplit('>').next().expect("a type"));
        let case = format!("values.tsv:{line}: {} :: {chain}", fields[1]);

        let mut input = &want[..];
        let decoded = match read_value(&last, &mut input) {
            Ok(value) if input.is_empty() => value,
            Ok(_) => {
                failures.push(format!(
                    "{case}: {} bytes are left after the value",
                    input.len()
                ));
                continue;
            }
            Err(e) => {
                failures.push(format!("{case}: the bytes do not read: {}", e.message()));
                continue;
            }
        };

        // The value read from the reference's text, the array `[v]` of the first type, and
        // cast to the last.
        if !holds_json(&first) {
            let DataType::Array(element) = &first else {
                unreachable!("built as an array")
            };
            let value = read_text(&first, &text).and_then(|array| {
                let cast = Caster::new(element, &last, CastMode::Cast)?;
                cast.cast(array.as_slice().expect("an array")[0].clone())
            });
            match value {
                Ok(value) => {
                    let mut got = Vec::new();
                    match write_value(&last, &value, &mut got) {
                        Ok(()) if got == want => {}
                        Ok(()) => failures.push(format!(
                            "{case}: encodes as {got:02X?}, the reference writes {want:02X?}"
                        )),
                        Err(e) => {
                            failures.push(format!("{case}: does not encode: {}", e.message()))
                        }
                    }
                    if value != decoded {
                        failures.push(format!(
                            "{case}: the bytes read as {decoded:?}, the text as {value:?}"
                        ));
                    }
                }
                Err(e) => failures.push(format!("{case}: the text does not read: {}", e.message())),
            }
        }

        // The decoded value encodes back to the same bytes; a JSON value, whose paths
        // The engine writes in no fixed order and this engine sorts, back to itself.
        let mut again = Vec::new();
        if let Err(e) = write_value(&last, &decoded, &mut again) {
            failures.push(format!(
                "{case}: the decoded value does not encode: {}",
                e.message()
            ));
        } else if holds_json(&last) {
            let back: Result<Value> = read_value(&last, &mut &again[..]);
            if back.as_ref().ok() != Some(&decoded) {
                failures.push(format!("{case}: the decoded value reads back as {back:?}"));
            }
        } else if again != want {
            failures.push(format!("{case}: the decoded value encodes as {again:02X?}"));
        }
    }
    report(failures, total);
}
