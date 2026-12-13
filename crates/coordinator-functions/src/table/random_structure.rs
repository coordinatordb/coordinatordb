/*! Native random schema generation used when `generateRandom` has no structure argument. */

use coordinator_types::Result;
use rand_pcg::Pcg64;
use rand_pcg::rand_core::Rng;

use super::super::TableFunctionColumn;

const MAX_COLUMNS: u64 = 128;
const MAX_TUPLE_ELEMENTS: u64 = 16;
const MAX_DEPTH: usize = 16;
const MAX_FIXED_STRING: u64 = 256;

const SIMPLE_TYPES: &[&str] = &[
    "Int8",
    "UInt8",
    "Int16",
    "UInt16",
    "Int32",
    "UInt32",
    "Int64",
    "UInt64",
    "Int128",
    "UInt128",
    "Int256",
    "UInt256",
    "Float32",
    "Float64",
    "Decimal32",
    "Decimal64",
    "Decimal128",
    "Decimal256",
    "Date",
    "Date32",
    "DateTime",
    "DateTime64",
    "String",
    "FixedString",
    "Enum8",
    "Enum16",
    "IPv4",
    "IPv6",
    "UUID",
];
const COMPLEX_TYPES: &[&str] = &["Nullable", "LowCardinality", "Array", "Tuple", "Map"];
const MAP_KEY_TYPES: &[&str] = &[
    "Int8",
    "UInt8",
    "Int16",
    "UInt16",
    "Int32",
    "UInt32",
    "Int64",
    "UInt64",
    "Int128",
    "UInt128",
    "Int256",
    "UInt256",
    "Date",
    "Date32",
    "DateTime",
    "String",
    "FixedString",
    "IPv4",
    "Enum8",
    "Enum16",
    "UUID",
    "LowCardinality",
];

pub(super) fn generate(seed: u64) -> Result<Vec<TableFunctionColumn>> {
    let mut rng = super::random::pcg(seed);
    let count = rng.next_u64() % MAX_COLUMNS + 1;
    let mut columns = Vec::with_capacity(count as usize);
    for index in 0..count {
        let name = format!("c{}", index + 1);
        let ty = random_type(&name, &mut rng, 0, true);
        columns.extend(super::structure::parse(&format!("{name} {ty}"))?);
    }
    Ok(columns)
}

fn random_type(column: &str, rng: &mut Pcg64, depth: usize, complex: bool) -> String {
    if complex && depth > MAX_DEPTH {
        return random_type(column, rng, depth, false);
    }
    let count = SIMPLE_TYPES.len() + if complex { COMPLEX_TYPES.len() } else { 0 };
    let index = rng.next_u64() as usize % count;
    if index >= SIMPLE_TYPES.len() {
        match COMPLEX_TYPES[index - SIMPLE_TYPES.len()] {
            "Nullable" => {
                return format!("Nullable({})", random_type(column, rng, depth + 1, false));
            }
            "LowCardinality" => {
                let nullable = !rng.next_u64().is_multiple_of(2);
                let inner = if !rng.next_u64().is_multiple_of(2) {
                    "String".to_owned()
                } else {
                    format!("FixedString({})", rng.next_u64() % MAX_FIXED_STRING + 1)
                };
                return if nullable {
                    format!("LowCardinality(Nullable({inner}))")
                } else {
                    format!("LowCardinality({inner})")
                };
            }
            "Array" => return format!("Array({})", random_type(column, rng, depth + 1, true)),
            "Map" => {
                return format!(
                    "Map({}, {})",
                    map_key_type(column, rng),
                    random_type(column, rng, depth + 1, true)
                );
            }
            "Tuple" => {
                let elements = rng.next_u64() % MAX_TUPLE_ELEMENTS + 1;
                let nested = !rng.next_u64().is_multiple_of(2);
                let named = !rng.next_u64().is_multiple_of(2);
                let kind = if nested { "Nested" } else { "Tuple" };
                let mut fields = Vec::with_capacity(elements as usize);
                for index in 0..elements {
                    let name = format!("e{}", index + 1);
                    let ty = random_type(&name, rng, depth + 1, true);
                    fields.push(if named || nested {
                        format!("{name} {ty}")
                    } else {
                        ty
                    });
                }
                return format!("{kind}({})", fields.join(", "));
            }
            _ => unreachable!(),
        }
    }
    match SIMPLE_TYPES[index] {
        "UInt8" if rng.next_u64().is_multiple_of(2) => "Bool".to_owned(),
        "FixedString" => format!("FixedString({})", rng.next_u64() % MAX_FIXED_STRING + 1),
        "DateTime64" => format!("DateTime64({})", rng.next_u64() % 10),
        "Decimal32" => format!("Decimal32({})", rng.next_u64() % 9 + 1),
        "Decimal64" => format!("Decimal64({})", rng.next_u64() % 18 + 1),
        "Decimal128" => format!("Decimal128({})", rng.next_u64() % 38 + 1),
        "Decimal256" => format!("Decimal256({})", rng.next_u64() % 76 + 1),
        "Enum8" => format!("Enum8({})", enum_values(column, rng, i16::from(i8::MAX))),
        "Enum16" => format!("Enum16({})", enum_values(column, rng, i16::MAX)),
        other => other.to_owned(),
    }
}

fn enum_values(column: &str, rng: &mut Pcg64, max: i16) -> String {
    let count = (rng.next_u64() % 16 + 1) as i32;
    let range = 2 * i32::from(max) + 3 - count;
    let mut values = (0..count)
        .map(|_| (rng.next_u64() % range as u64) as i32 - i32::from(max) - 1)
        .collect::<Vec<_>>();
    values.sort();
    for (index, value) in values.iter_mut().enumerate() {
        *value += index as i32;
    }
    shuffle(&mut values, rng);
    values
        .into_iter()
        .enumerate()
        .map(|(index, value)| format!("'{column}V{index}' = {value}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn shuffle(values: &mut [i32], rng: &mut Pcg64) {
    for index in 1..values.len() {
        values.swap(index, rng.next_u64() as usize % (index + 1));
    }
}

fn map_key_type(column: &str, rng: &mut Pcg64) -> String {
    match MAP_KEY_TYPES[rng.next_u64() as usize % MAP_KEY_TYPES.len()] {
        "FixedString" => format!("FixedString({})", rng.next_u64() % MAX_FIXED_STRING + 1),
        "LowCardinality" => {
            if !rng.next_u64().is_multiple_of(2) {
                "LowCardinality(String)".to_owned()
            } else {
                format!(
                    "LowCardinality(FixedString({}))",
                    rng.next_u64() % MAX_FIXED_STRING + 1
                )
            }
        }
        "Enum8" => format!("Enum8({})", enum_values(column, rng, i16::from(i8::MAX))),
        "Enum16" => format!("Enum16({})", enum_values(column, rng, i16::MAX)),
        other => other.to_owned(),
    }
}
