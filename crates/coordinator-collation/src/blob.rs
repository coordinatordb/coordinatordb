/*!
 * The embedded collation data, `data/collation.bin`, which `coordinator-collation-gen`
 * writes from ICU's binary data (see `data/generate.sh`; the layout is in the
 * generator's `write.rs`): the root collation, the NFC data, the tailorings, and per
 * collation locale its default collation type and what each type it has opens.
 *
 * The data is (c) Unicode, Inc., under the Unicode License v3,
 * <https://www.unicode.org/license.txt>.
 */

use std::sync::OnceLock;

use crate::view::{u16_at, u32_at};

/** The blob. */
static BYTES: &[u8] = include_bytes!("../data/collation.bin");

/** The magic bytes the blob starts with. */
const MAGIC: &[u8; 8] = b"CDBCOLL\0";
/** The blob format this crate reads. */
const FORMAT: u32 = 1;
/** The target of a type that opens the root collation. */
const ROOT: u32 = u32::MAX;
/** The target of a type whose table has no binary, on which ICU fails. */
const NO_DATA: u32 = u32::MAX - 1;
/** The size of a locale record. */
const LOCALE_RECORD: usize = 20;
/** The size of a type record. */
const TYPE_RECORD: usize = 12;

/** What a collation type of a locale opens. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    /** The root collation. */
    Root,
    /** The tailoring with this index. */
    Tailoring(usize),
    /** Nothing: ICU fails to open the type (`ja` `private-kana`). */
    NoData,
}

/** The sections of the blob. */
#[derive(Debug)]
pub(crate) struct Blob {
    /** The root collation, `coll/ucadata.icu` without its data header. */
    pub(crate) root: &'static [u8],
    /** The NFC data, `nfc.nrm` without its data header. */
    pub(crate) nfc: &'static [u8],
    /** The tailorings, each a `%%CollationBin` without its data header. */
    tailorings: Vec<&'static [u8]>,
    /** The locale records, sorted by name. */
    locales: &'static [u8],
    /** The type records, each locale's sorted by name. */
    types: &'static [u8],
    /** The names the records point into. */
    strings: &'static [u8],
}

/**
 * The blob, read on first use.
 *
 * # Panics
 *
 * Panics if the embedded blob is malformed, which the crate's tests rule out.
 */
pub(crate) fn blob() -> &'static Blob {
    static BLOB: OnceLock<Blob> = OnceLock::new();
    BLOB.get_or_init(|| {
        Blob::new(BYTES).unwrap_or_else(|e| panic!("the embedded collation data: {e}"))
    })
}

impl Blob {
    /**
     * Read the blob `bytes`.
     *
     * # Errors
     *
     * Fails when `bytes` has no blob header of format 1 or a section past its end.
     */
    fn new(bytes: &'static [u8]) -> Result<Blob, String> {
        if bytes.get(..8) != Some(MAGIC.as_slice()) || u32_at(bytes, 8) != Some(FORMAT) {
            return Err("no collation blob of format 1".into());
        }
        let pair = |at: usize| -> Result<(usize, usize), String> {
            match (u32_at(bytes, at), u32_at(bytes, at + 4)) {
                (Some(a), Some(b)) => Ok((a as usize, b as usize)),
                _ => Err("the blob header is cut short".into()),
            }
        };
        let section = |at: usize, unit: usize| -> Result<&'static [u8], String> {
            let (offset, count) = pair(at)?;
            bytes
                .get(offset..offset + count * unit)
                .ok_or_else(|| format!("the blob section at {at} lies past its end"))
        };
        let table = section(40, 8)?;
        let mut tailorings = Vec::with_capacity(table.len() / 8);
        for i in 0..table.len() / 8 {
            let (offset, length) = pair_in(table, 8 * i);
            tailorings.push(
                bytes
                    .get(offset..offset + length)
                    .ok_or("a tailoring lies past the blob's end")?,
            );
        }
        let blob = Blob {
            root: section(24, 1)?,
            nfc: section(32, 1)?,
            tailorings,
            locales: section(48, LOCALE_RECORD)?,
            types: section(56, TYPE_RECORD)?,
            strings: section(64, 1)?,
        };
        // Every name and type index of the records lies inside the blob.
        for i in 0..blob.locales.len() / LOCALE_RECORD {
            let r = &blob.locales[LOCALE_RECORD * i..];
            blob.string(
                u32_at(r, 0).unwrap_or(0),
                u32::from(u16_at(r, 4).unwrap_or(0)),
            )?;
            blob.string(
                u32_at(r, 8).unwrap_or(0),
                u32::from(u16_at(r, 6).unwrap_or(0)),
            )?;
            let (first, count) = pair_in(r, 12);
            if (first + count) * TYPE_RECORD > blob.types.len() {
                return Err("a locale's types lie past the type records".into());
            }
        }
        for i in 0..blob.types.len() / TYPE_RECORD {
            let r = &blob.types[TYPE_RECORD * i..];
            let (at, length) = pair_in(r, 0);
            blob.string(at as u32, length as u32)?;
            let target = u32_at(r, 8).unwrap_or(0);
            if target != ROOT && target != NO_DATA && target as usize >= blob.tailorings.len() {
                return Err("a type names a tailoring the blob does not have".into());
            }
        }
        Ok(blob)
    }

    /** The name at `at` of `length` bytes. */
    fn string(&self, at: u32, length: u32) -> Result<&'static str, String> {
        let (at, length) = (at as usize, length as usize);
        self.strings
            .get(at..at + length)
            .and_then(|b| std::str::from_utf8(b).ok())
            .ok_or_else(|| "a name lies past the blob's strings".to_string())
    }

    /** The tailoring with index `i`: a `%%CollationBin` without its data header. */
    pub(crate) fn tailoring(&self, i: usize) -> &'static [u8] {
        self.tailorings[i]
    }

    /** The number of tailorings. */
    pub(crate) fn tailoring_count(&self) -> usize {
        self.tailorings.len()
    }

    /**
     * What the collation locale `locale` (as `LOCALES` spells it) opens for the collation
     * type `requested` (lowercase; `None` for the default type), with ICU's type fallback
     * (`CollationLoader::loadFromBundle` and `loadFromCollations`): a type the locale does
     * not have falls back from `search...` to `search`, then to the default type, then to
     * `standard`, then to the root collation.
     *
     * # Returns
     *
     * The target; `None` when the blob has no such locale.
     *
     * # Examples
     *
     * ```ignore
     * assert_eq!(blob().find("de", Some("xyz")), blob().find("de", None));
     * ```
     */
    pub(crate) fn find(&self, locale: &str, requested: Option<&str>) -> Option<Target> {
        let record = self.locale_record(locale)?;
        let default = self
            .string(u32_at(record, 8)?, u32::from(u16_at(record, 6)?))
            .ok()?;
        let (first, count) = pair_in(record, 12);
        let types = &self.types[first * TYPE_RECORD..(first + count) * TYPE_RECORD];
        let lookup = |name: &str| -> Option<Target> {
            let mut lo = 0;
            let mut hi = count;
            while lo < hi {
                let mid = (lo + hi) / 2;
                let r = &types[mid * TYPE_RECORD..];
                let (at, length) = pair_in(r, 0);
                let key = self.string(at as u32, length as u32).ok()?;
                match key.cmp(name) {
                    std::cmp::Ordering::Less => lo = mid + 1,
                    std::cmp::Ordering::Greater => hi = mid,
                    std::cmp::Ordering::Equal => {
                        return Some(match u32_at(r, 8)? {
                            ROOT => Target::Root,
                            NO_DATA => Target::NoData,
                            i => Target::Tailoring(i as usize),
                        });
                    }
                }
            }
            None
        };

        // The types tried so far, so that no fallback runs twice.
        let mut name = requested.unwrap_or(default).to_string();
        let mut tried_default = name == default;
        let mut tried_search = name == "search";
        let mut tried_standard = name == "standard";
        loop {
            if let Some(target) = lookup(&name) {
                return Some(target);
            }
            if !tried_search && name.len() > 6 && name.starts_with("search") {
                // From "searchjl" and the like to "search".
                tried_search = true;
                name.truncate(6);
            } else if !tried_default {
                tried_default = true;
                name = default.to_string();
            } else if !tried_standard {
                tried_standard = true;
                name = "standard".to_string();
            } else {
                return Some(Target::Root);
            }
        }
    }

    /** The locale record of `locale`, by binary search. */
    fn locale_record(&self, locale: &str) -> Option<&'static [u8]> {
        let count = self.locales.len() / LOCALE_RECORD;
        let mut lo = 0;
        let mut hi = count;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let r = &self.locales[mid * LOCALE_RECORD..(mid + 1) * LOCALE_RECORD];
            let name = self.string(u32_at(r, 0)?, u32::from(u16_at(r, 4)?)).ok()?;
            match name.cmp(locale) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(r),
            }
        }
        None
    }
}

/** The two `u32` at `at` of `record`, as `usize`; zero past its end. */
fn pair_in(record: &[u8], at: usize) -> (usize, usize) {
    (
        u32_at(record, at).unwrap_or(0) as usize,
        u32_at(record, at + 4).unwrap_or(0) as usize,
    )
}

#[cfg(test)]
mod tests {
    use super::{Target, blob};
    use crate::locales::LOCALES;

    #[test]
    fn every_collation_locale_is_in_the_blob() {
        for &locale in LOCALES {
            assert!(blob().find(locale, None).is_some(), "{locale}");
        }
        assert_eq!(blob().find("xx", None), None);
    }

    #[test]
    fn a_type_falls_back_as_in_icu() {
        let b = blob();
        // de has phonebook; its standard is the root's; xyz is the default.
        assert!(matches!(
            b.find("de", Some("phonebook")),
            Some(Target::Tailoring(_))
        ));
        assert_eq!(b.find("de", Some("xyz")), b.find("de", None));
        // zh: the default is pinyin, standard is the root collation.
        assert_eq!(b.find("zh", None), b.find("zh", Some("pinyin")));
        assert_eq!(b.find("zh", Some("standard")), Some(Target::Root));
        // searchjl falls back to search where a locale has no searchjl of its own.
        assert_eq!(b.find("de", Some("searchjl")), b.find("de", Some("search")));
        assert_ne!(b.find("ko", Some("searchjl")), b.find("ko", Some("search")));
        // private-kana opens nothing for ja and falls back to the default elsewhere.
        assert_eq!(b.find("ja", Some("private-kana")), Some(Target::NoData));
        assert_eq!(b.find("en", Some("private-kana")), b.find("en", None));
    }
}
