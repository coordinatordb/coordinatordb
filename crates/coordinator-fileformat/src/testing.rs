/*!
 * Random types and values for the property tests of the codecs: a seeded generator, so
 * a failing case repeats from its seed, and no dependency outside the workspace.
 */

use coordinator_types::{
    DataType, DecimalWidth, GeoKind, I256, JsonObject, U256, Value, bf16_from_f64, bf16_to_f32,
    f16_from_f64, f16_to_f64,
};

/** SplitMix64: small, fast, and good enough to spread test cases. */
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /** A number in `0..n`. */
    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /** True with probability `1/n`. */
    pub(crate) fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    pub(crate) fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

/** Types without parameters worth varying, and a few with fixed ones. */
const SCALARS: &[&str] = &[
    "Bool",
    "UInt8",
    "UInt16",
    "UInt32",
    "UInt64",
    "UInt128",
    "UInt256",
    "Int8",
    "Int16",
    "Int32",
    "Int64",
    "Int128",
    "Int256",
    "Float16",
    "BFloat16",
    "Float32",
    "Float64",
    "Decimal(9, 2)",
    "Decimal(18, 18)",
    "Decimal(38, 5)",
    "Decimal(76, 10)",
    "String",
    "FixedString(1)",
    "FixedString(3)",
    "Date",
    "Date32",
    "DateTime",
    "DateTime('Asia/Kolkata')",
    "DateTime64(3)",
    "Time",
    "Time64(6)",
    "UUID",
    "IPv4",
    "IPv6",
    "Enum8('a' = -128, 'b' = 0, 'c' = 127)",
    "Enum16('x' = -1000, 'y' = 1000)",
    "IntervalSecond",
    "AggregateFunction(sum, UInt64)",
];

/** Types that may be a `Map` key. */
const MAP_KEYS: &[&str] = &[
    "String",
    "UInt8",
    "Int64",
    "FixedString(2)",
    "UUID",
    "Date",
    "LowCardinality(String)",
];

/**
 * The name of a random type nesting at most `depth` levels of containers. Not every name
 * is a valid type (a `Variant` of two similar members, say); [`random_type`] retries.
 */
fn type_name(rng: &mut Rng, depth: usize) -> String {
    let scalar = |rng: &mut Rng| rng.pick(SCALARS).to_string();
    if depth == 0 || rng.one_in(3) {
        return match rng.below(12) {
            0 => format!("Nullable({})", scalar(rng)),
            1 => rng
                .pick(&[
                    "LowCardinality(String)",
                    "LowCardinality(Nullable(String))",
                    "LowCardinality(UInt32)",
                ])
                .to_string(),
            2 => rng
                .pick(&[
                    "Point",
                    "Ring",
                    "Polygon",
                    "MultiPolygon",
                    "Geometry",
                    "QBit(Float32, 3)",
                    "QBit(BFloat16, 1)",
                ])
                .to_string(),
            3 => rng
                .pick(&["Dynamic", "SimpleAggregateFunction(max, Nullable(String))"])
                .to_string(),
            _ => scalar(rng),
        };
    }
    let inner = |rng: &mut Rng| type_name(rng, depth - 1);
    match rng.below(7) {
        0 | 1 => format!("Array({})", inner(rng)),
        2 => {
            let n = 1 + rng.below(3);
            let elements: Vec<String> = (0..n).map(|_| inner(rng)).collect();
            if rng.one_in(2) {
                format!("Tuple({})", elements.join(", "))
            } else {
                let named: Vec<String> = elements
                    .iter()
                    .enumerate()
                    .map(|(i, t)| format!("f{i} {t}"))
                    .collect();
                format!("Tuple({})", named.join(", "))
            }
        }
        3 => format!("Map({}, {})", rng.pick(MAP_KEYS), inner(rng)),
        4 => {
            let n = 1 + rng.below(3);
            let members: Vec<String> = (0..n).map(|_| scalar(rng)).collect();
            format!("Variant({})", members.join(", "))
        }
        5 => format!("Nested(a {}, b {})", inner(rng), scalar(rng)),
        _ => rng
            .pick(&[
                "JSON",
                "JSON(a UInt8, b.c Nullable(String))",
                "JSON(max_dynamic_types = 2)",
            ])
            .to_string(),
    }
}

/** A random valid type nesting at most `depth` levels of containers. */
pub(crate) fn random_type(rng: &mut Rng, depth: usize) -> DataType {
    loop {
        if let Ok(ty) = DataType::from_name(&type_name(rng, depth)) {
            return ty;
        }
    }
}

/** Bytes for strings: few distinct ones, so equal values and shared prefixes are common, with the bytes the encodings treat specially. */
const BYTES: &[u8] = b"\0\x01\xff aAbB";

fn random_bytes(rng: &mut Rng, len: usize) -> Box<[u8]> {
    (0..len).map(|_| *rng.pick(BYTES)).collect()
}

/** A random float with the special values often: zeros of both signs, infinities, NaNs of several payloads. */
fn random_f64(rng: &mut Rng) -> f64 {
    match rng.below(8) {
        0 => *rng.pick(&[
            0.0,
            -0.0,
            1.0,
            -1.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::MAX,
        ]),
        1 => f64::from_bits(*rng.pick(&[
            0x7ff8_0000_0000_0000,
            0xfff8_0000_0000_0001,
            0x7ff0_0000_0000_0001,
        ])),
        2 => rng.below(5) as f64 - 2.0,
        _ => f64::from_bits(rng.next()),
    }
}

/** A random signed number of `bits` bits, small ones often. */
fn random_signed(rng: &mut Rng, bits: u32) -> i64 {
    if rng.one_in(2) {
        return rng.below(5) as i64 - 2;
    }
    let v = rng.next() as i64;
    v << (64 - bits) >> (64 - bits)
}

/** A random unsigned number of `bits` bits, small ones often. */
fn random_unsigned(rng: &mut Rng, bits: u32) -> u64 {
    if rng.one_in(2) {
        return rng.below(3) as u64;
    }
    rng.next() >> (64 - bits)
}

/** A random value of `ty` that keeps the representation contract of [`Value`]. */
pub(crate) fn random_value(rng: &mut Rng, ty: &DataType) -> Value {
    match ty {
        DataType::Nullable(inner) => {
            if rng.one_in(4) {
                Value::Null
            } else {
                random_value(rng, inner)
            }
        }
        DataType::LowCardinality(inner) => random_value(rng, inner),
        DataType::SimpleAggregateFunction(sig) => random_value(rng, &sig.args[0]),
        DataType::Bool => Value::UInt64(rng.below(2) as u64),
        DataType::UInt8 => Value::UInt64(random_unsigned(rng, 8)),
        DataType::UInt16 | DataType::Date => Value::UInt64(random_unsigned(rng, 16)),
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => {
            Value::UInt64(random_unsigned(rng, 32))
        }
        DataType::UInt64 => Value::UInt64(random_unsigned(rng, 64)),
        DataType::Int8 => Value::Int64(random_signed(rng, 8)),
        DataType::Int16 => Value::Int64(random_signed(rng, 16)),
        DataType::Int32 => Value::Int64(random_signed(rng, 32)),
        DataType::Date32 => Value::Int64(rng.below(146_097) as i64 - 25_567),
        DataType::Time => Value::Int64(rng.below(7_199_999) as i64 - 3_599_999),
        DataType::Int64
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_) => Value::Int64(random_signed(rng, 64)),
        DataType::Enum8(def) | DataType::Enum16(def) => {
            Value::Int64(i64::from(rng.pick(def.items()).1))
        }
        DataType::Float16 => {
            let bits = if rng.one_in(3) {
                f16_from_f64(random_f64(rng))
            } else {
                rng.next() as u16
            };
            Value::Float64(f16_to_f64(bits))
        }
        DataType::BFloat16 => {
            let bits = if rng.one_in(3) {
                bf16_from_f64(random_f64(rng))
            } else {
                rng.next() as u16
            };
            Value::Float64(f64::from(bf16_to_f32(bits)))
        }
        DataType::Float32 => {
            let v = if rng.one_in(3) {
                random_f64(rng) as f32
            } else {
                f32::from_bits(rng.next() as u32)
            };
            Value::Float64(f64::from(v))
        }
        DataType::Float64 => Value::Float64(random_f64(rng)),
        DataType::Decimal { precision, .. } => match DecimalWidth::of_precision(*precision) {
            DecimalWidth::W32 => Value::Int64(random_signed(rng, 32)),
            DecimalWidth::W64 => Value::Int64(random_signed(rng, 64)),
            DecimalWidth::W128 => Value::Int128(random_limbs(rng)),
            DecimalWidth::W256 => Value::Int256(Box::new(I256(random_limbs(rng)))),
        },
        DataType::UInt128 | DataType::Uuid | DataType::IPv6 => Value::UInt128(random_limbs(rng)),
        DataType::Int128 => Value::Int128(random_limbs(rng)),
        DataType::UInt256 => Value::UInt256(Box::new(U256(random_limbs(rng)))),
        DataType::Int256 => Value::Int256(Box::new(I256(random_limbs(rng)))),
        DataType::String => {
            let len = rng.below(5);
            Value::String(random_bytes(rng, len))
        }
        DataType::FixedString(n) => Value::String(random_bytes(rng, *n as usize)),
        DataType::AggregateFunction(_) => {
            let len = rng.below(4);
            Value::AggState(random_bytes(rng, len))
        }
        DataType::Bitmap => {
            let len = rng.below(6);
            Value::Bitmap(coordinator_types::BitmapValue::from_iter(
                (0..len).map(|_| rng.next() % 10_000),
            ))
        }
        DataType::Array(element) => Value::Array(random_items(rng, element)),
        DataType::QBit(def) => Value::Array(
            (0..def.dimension)
                .map(|_| random_value(rng, &def.element))
                .collect(),
        ),
        DataType::Nested(def) => {
            let len = rng.below(3);
            Value::Array(
                (0..len)
                    .map(|_| {
                        Value::Tuple(def.elements.iter().map(|t| random_value(rng, t)).collect())
                    })
                    .collect(),
            )
        }
        DataType::Tuple(def) => {
            Value::Tuple(def.elements.iter().map(|t| random_value(rng, t)).collect())
        }
        DataType::Map(def) => {
            let len = rng.below(3);
            Value::Map(
                (0..len)
                    .map(|_| (random_value(rng, &def.key), random_value(rng, &def.value)))
                    .collect(),
            )
        }
        DataType::Variant(def) => {
            if rng.one_in(4) {
                Value::Null
            } else {
                let d = rng.below(def.members.len());
                Value::Variant(Box::new((d as u8, random_value(rng, &def.members[d]))))
            }
        }
        DataType::Dynamic { .. } => random_dynamic(rng),
        DataType::Json(def) => {
            let mut paths: Vec<(Box<str>, Value)> = def
                .typed_paths
                .iter()
                .map(|(p, t)| (p.clone(), random_value(rng, t)))
                .collect();
            for path in ["k", "m.n", "z"] {
                if rng.one_in(2) {
                    let value = loop {
                        match random_dynamic(rng) {
                            Value::Null => continue,
                            value => break value,
                        }
                    };
                    paths.push((path.into(), value));
                }
            }
            paths.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Json(Box::new(JsonObject {
                paths: paths.into(),
            }))
        }
        DataType::Geo(kind) => random_geo(rng, *kind),
        DataType::Nothing => Value::Null,
    }
}

fn random_limbs<const N: usize>(rng: &mut Rng) -> [u64; N] {
    let mut limbs = [0u64; N];
    if rng.one_in(2) {
        // Small values, negative ones included, share their high limbs.
        let small = rng.below(5) as i64 - 2;
        limbs.iter_mut().enumerate().for_each(|(i, l)| {
            *l = if i == 0 {
                small as u64
            } else {
                (small >> 63) as u64
            }
        });
    } else {
        limbs.iter_mut().for_each(|l| *l = rng.next());
    }
    limbs
}

fn random_items(rng: &mut Rng, element: &DataType) -> Box<[Value]> {
    let len = rng.below(4);
    (0..len).map(|_| random_value(rng, element)).collect()
}

/** A random `Dynamic` value: NULL, or a value of one of a few types. */
fn random_dynamic(rng: &mut Rng) -> Value {
    if rng.one_in(4) {
        return Value::Null;
    }
    let ty = DataType::from_name(rng.pick(&[
        "Int64",
        "String",
        "Float64",
        "UInt8",
        "Array(Nullable(Int64))",
        "Tuple(a String)",
    ]))
    .expect("a valid type");
    let value = random_value(rng, &ty);
    Value::Dynamic(Box::new((ty, value)))
}

fn random_geo(rng: &mut Rng, kind: GeoKind) -> Value {
    match kind {
        GeoKind::Point => Value::Tuple(Box::new([
            Value::Float64(random_f64(rng)),
            Value::Float64(random_f64(rng)),
        ])),
        GeoKind::Geometry => {
            if rng.one_in(4) {
                Value::Null
            } else {
                let d = rng.below(GeoKind::GEOMETRY_MEMBERS.len());
                Value::Variant(Box::new((
                    d as u8,
                    random_geo(rng, GeoKind::GEOMETRY_MEMBERS[d]),
                )))
            }
        }
        array => {
            let part = array.part().expect("every other kind is an array");
            let len = rng.below(3);
            Value::Array((0..len).map(|_| random_geo(rng, part)).collect())
        }
    }
}
