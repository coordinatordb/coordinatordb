/*!
 * The two outputs: `collation.bin`, the blob `coordinator-collation` embeds, and
 * `scripts.rs`, its table of Script names.
 *
 * The blob layout is the one `coordinator-collation`'s `blob.rs` reads (all integers
 * little-endian, every payload on a 16-byte boundary):
 *
 * | Offset | Field | |
 * |---|---|---|
 * | 0 | magic | `CDBCOLL\0` |
 * | 8 | `u32` format | [`FORMAT`] |
 * | 12 | `[u8; 4]` | ICU version (`78.1.0.0`) |
 * | 16 | `[u8; 4]` | data version of the root collation (its UCA version) |
 * | 20 | `[u8; 4]` | data version of the NFC data (its Unicode version) |
 * | 24 | `u32` offset, `u32` length | the root collation, `coll/ucadata.icu` without its header |
 * | 32 | `u32` offset, `u32` length | the NFC data, `nfc.nrm` without its header |
 * | 40 | `u32` offset, `u32` count | tailorings: per tailoring a `u32` offset and `u32` length of a `%%CollationBin` without its header |
 * | 48 | `u32` offset, `u32` count | locales, sorted by name: 20-byte records |
 * | 56 | `u32` offset, `u32` count | types: 12-byte records, each locale's sorted by name |
 * | 64 | `u32` offset, `u32` length | strings: the UTF-8 names the records point into |
 * | 72 | `u64` | zero |
 *
 * A locale record is the name (`u32` string offset, `u16` length), the length and
 * offset of the default type (`u16`, `u32`), and the index and count of the locale's
 * type records (`u32`, `u32`). A type record is the name (`u32` offset, `u32` length)
 * and its target: a tailoring index, [`ROOT`], or [`NO_DATA`].
 */

use std::collections::HashMap;

use crate::resolve::{Resolved, Target};

/** The blob's format version. */
pub const FORMAT: u32 = 1;
/** The magic bytes the blob starts with. */
pub const MAGIC: &[u8; 8] = b"CDBCOLL\0";
/** The target of a type that opens the root collation. */
pub const ROOT: u32 = u32::MAX;
/** The target of a type whose table has no binary, on which ICU fails. */
pub const NO_DATA: u32 = u32::MAX - 1;
/** The size of the header. */
const HEADER: usize = 80;

/** What goes into the blob. */
pub struct Inputs<'a> {
    /** The ICU version, `[78, 1, 0, 0]`. */
    pub icu_version: [u8; 4],
    /** The data version of `coll/ucadata.icu`. */
    pub uca_version: [u8; 4],
    /** The data version of `nfc.nrm`. */
    pub unicode_version: [u8; 4],
    /** The payload of `coll/ucadata.icu`. */
    pub root: &'a [u8],
    /** The payload of `nfc.nrm`. */
    pub nfc: &'a [u8],
    /** The collation locales and what they resolve to; tailorings without their header. */
    pub locales: Vec<(&'a str, Resolved<'a>)>,
}

/** Append zero bytes to `out` up to a multiple of 16. */
fn align(out: &mut Vec<u8>) {
    while !out.len().is_multiple_of(16) {
        out.push(0);
    }
}

/** A `u32` field of the blob, checked to fit. */
fn u32_of(n: usize) -> u32 {
    u32::try_from(n).expect("the collation blob stays below 4 GiB")
}

/**
 * The blob for `inputs`, laid out as the module docs describe. Equal tailorings (a
 * locale and its alias, `sr_Latn` and `sr_Latn_RS`) are stored once.
 *
 * # Examples
 *
 * ```ignore
 * std::fs::write("collation.bin", write::blob(&inputs))?;
 * ```
 */
pub fn blob(inputs: &Inputs<'_>) -> Vec<u8> {
    let mut out = vec![0u8; HEADER];
    let section = |out: &mut Vec<u8>, bytes: &[u8]| -> (u32, u32) {
        align(out);
        let at = out.len();
        out.extend_from_slice(bytes);
        (u32_of(at), u32_of(bytes.len()))
    };
    let root = section(&mut out, inputs.root);
    let nfc = section(&mut out, inputs.nfc);

    // Tailorings, each once, in the order the locales first name them.
    let mut tailoring_index: HashMap<&[u8], u32> = HashMap::new();
    let mut tailorings: Vec<(u32, u32)> = Vec::new();
    for (_, resolved) in &inputs.locales {
        for target in resolved.types.values() {
            if let Target::Tailoring(bytes) = *target
                && !tailoring_index.contains_key(bytes)
            {
                tailoring_index.insert(bytes, u32_of(tailorings.len()));
                tailorings.push(section(&mut out, bytes));
            }
        }
    }

    let mut strings: Vec<u8> = Vec::new();
    let mut string_at: HashMap<String, u32> = HashMap::new();
    let mut intern = |s: &str| -> u32 {
        *string_at.entry(s.to_string()).or_insert_with(|| {
            let at = u32_of(strings.len());
            strings.extend_from_slice(s.as_bytes());
            at
        })
    };
    let mut locales = inputs.locales.iter().collect::<Vec<_>>();
    locales.sort_by(|a, b| a.0.cmp(b.0));
    let mut locale_records = Vec::new();
    let mut type_records = Vec::new();
    for (name, resolved) in locales {
        let first = type_records.len() / 12;
        for (type_name, target) in &resolved.types {
            let target = match *target {
                Target::Root => ROOT,
                Target::NoData => NO_DATA,
                Target::Tailoring(bytes) => tailoring_index[bytes],
            };
            type_records.extend_from_slice(&intern(type_name).to_le_bytes());
            type_records.extend_from_slice(&u32_of(type_name.len()).to_le_bytes());
            type_records.extend_from_slice(&target.to_le_bytes());
        }
        locale_records.extend_from_slice(&intern(name).to_le_bytes());
        locale_records.extend_from_slice(
            &u16::try_from(name.len())
                .expect("a short locale name")
                .to_le_bytes(),
        );
        let default_len = u16::try_from(resolved.default_type.len()).expect("a short default type");
        locale_records.extend_from_slice(&default_len.to_le_bytes());
        locale_records.extend_from_slice(&intern(&resolved.default_type).to_le_bytes());
        locale_records.extend_from_slice(&u32_of(first).to_le_bytes());
        locale_records.extend_from_slice(&u32_of(resolved.types.len()).to_le_bytes());
    }
    let mut tailoring_table = Vec::new();
    for (at, len) in &tailorings {
        tailoring_table.extend_from_slice(&at.to_le_bytes());
        tailoring_table.extend_from_slice(&len.to_le_bytes());
    }
    let tailoring_table = section(&mut out, &tailoring_table);
    let locale_table = section(&mut out, &locale_records);
    let type_table = section(&mut out, &type_records);
    let string_table = section(&mut out, &strings);

    out[0..8].copy_from_slice(MAGIC);
    out[8..12].copy_from_slice(&FORMAT.to_le_bytes());
    out[12..16].copy_from_slice(&inputs.icu_version);
    out[16..20].copy_from_slice(&inputs.uca_version);
    out[20..24].copy_from_slice(&inputs.unicode_version);
    let pairs = [
        root,
        nfc,
        (tailoring_table.0, u32_of(tailorings.len())),
        (locale_table.0, u32_of(inputs.locales.len())),
        (type_table.0, u32_of(type_records.len() / 12)),
        string_table,
    ];
    for (i, (a, b)) in pairs.into_iter().enumerate() {
        out[24 + 8 * i..28 + 8 * i].copy_from_slice(&a.to_le_bytes());
        out[28 + 8 * i..32 + 8 * i].copy_from_slice(&b.to_le_bytes());
    }
    out
}

/**
 * The source of `scripts.rs`: the Script names `names` (normalized, sorted, with their
 * `UScriptCode`) as a sorted const table.
 */
pub fn scripts_rs(names: &[(String, i32)], icu_version: &str) -> String {
    let mut s = format!(
        "/*!\n * The names of the Script property values, which `colReorder` (`kr`) reads its script\n \
         * codes with: written by `coordinator-collation-gen` from ICU {icu_version}'s `pnames.icu`\n \
         * (see `data/generate.sh`). Do not edit.\n */\n\n\
         /**\n * Every name of every Script value as ICU matches names (ASCII lowercase, without `-`,\n \
         * `_`, and ASCII white space), with its `UScriptCode`, sorted by name.\n */\n\
         #[rustfmt::skip]\n\
         pub(crate) const SCRIPT_NAMES: &[(&str, u16)] = &[\n"
    );
    let mut line = String::new();
    for (name, code) in names {
        let item = format!("(\"{name}\", {code}),");
        if line.len() + 1 + item.len() > 96 {
            s.push_str("   ");
            s.push_str(&line);
            s.push('\n');
            line.clear();
        }
        line.push(' ');
        line.push_str(&item);
    }
    if !line.is_empty() {
        s.push_str("   ");
        s.push_str(&line);
        s.push('\n');
    }
    s.push_str("];\n");
    s
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{Inputs, ROOT, blob, scripts_rs};
    use crate::resolve::{Resolved, Target};

    fn u32_at(b: &[u8], at: usize) -> usize {
        u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as usize
    }

    #[test]
    fn equal_tailorings_are_stored_once() {
        let bin: &[u8] = &[7, 7, 7];
        let resolved = |default: &str| Resolved {
            default_type: default.into(),
            types: BTreeMap::from([
                ("standard".to_string(), Target::Tailoring(bin)),
                ("x".to_string(), Target::Root),
            ]),
        };
        let inputs = Inputs {
            icu_version: [78, 1, 0, 0],
            uca_version: [0; 4],
            unicode_version: [17, 0, 0, 0],
            root: &[1, 2],
            nfc: &[3],
            locales: vec![("b", resolved("standard")), ("a", resolved("x"))],
        };
        let b = blob(&inputs);
        assert_eq!(&b[0..8], b"CDBCOLL\0");
        let (tailorings, count) = (u32_at(&b, 40), u32_at(&b, 44));
        assert_eq!(count, 1);
        let (at, len) = (u32_at(&b, tailorings), u32_at(&b, tailorings + 4));
        assert_eq!(&b[at..at + len], bin);
        assert_eq!(at % 16, 0);
        // Locales sorted by name; "a" first, its types sorted, "x" the root.
        let (locales, types, strings) = (u32_at(&b, 48), u32_at(&b, 56), u32_at(&b, 64));
        let name_at = strings + u32_at(&b, locales);
        assert_eq!(&b[name_at..name_at + 1], b"a");
        let first_type = types + 12 * u32_at(&b, locales + 12);
        assert_eq!(u32_at(&b, first_type + 8), 0);
        assert_eq!(u32_at(&b, first_type + 20) as u32, ROOT);
    }

    #[test]
    fn the_script_table_is_rust() {
        let s = scripts_rs(&[("grek".into(), 14), ("greek".into(), 14)], "78.1");
        assert!(s.contains("pub(crate) const SCRIPT_NAMES: &[(&str, u16)] = &[\n    (\"grek\", 14), (\"greek\", 14),\n];"));
    }
}
