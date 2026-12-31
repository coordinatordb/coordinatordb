/*!
 * Locale collation for `ORDER BY s COLLATE 'locale'`.
 *
 * This crate ports ICU4C's collation algorithm, normalization, settings, and trie
 * readers over ICU 78.1 binary data (CLDR 48, Unicode 17). Embedded data includes the
 * root collation, locale tailorings, and NFC tables. `data/generate.sh` builds
 * `data/collation.bin` from the pinned ICU release.
 *
 * A [`LocaleCollator`] turns a string into a sort key, bytes that compare (`memcmp`) as
 * the strings compare under the locale. A sort makes one key per row and then compares
 * bytes, instead of running the collation algorithm for each of its comparisons. The
 * keys live only for the sort: they are not stored, so a later data release that changes
 * their bytes changes nothing on disk.
 *
 * # Collation names
 *
 * Name parsing folds ASCII case and checks the base locale against the 145 entries
 * published in `system.collations` (`de`, `sr_Latn_RS`,
 * `zh_Hant_TW`, ...). ICU reads the name in one of three forms:
 *
 * * a locale ID, `en`, `sr_Latn_RS`, `en-US` (`-` and `_` alike, any ASCII case);
 * * a locale ID with keywords after `@`, `de@collation=phonebook;colStrength=primary`;
 * * a BCP 47 language tag with a `-u-` extension, `de-u-co-phonebk-ks-level1`, which ICU
 *   takes for this form when the name has no `@` and one of its subtags is a single
 *   character (a singleton such as `u` or `x`).
 *
 * A tag's `-u-` keys and types are ICU's keywords under their BCP 47 names: `ks-level1`
 * is `colStrength=primary`. ICU applies the collation keywords below, ignores every
 * other keyword (`-u-nu-arab`, `-x-...` private use, other extensions), and refuses a
 * collation keyword whose value it does not know:
 *
 * | Keyword (`@` form) | BCP 47 key | Values |
 * |---|---|---|
 * | `colStrength` | `ks` | `primary` (`level1`), `secondary` (`level2`), `tertiary` (`level3`), `quaternary` (`level4`), `identical` (`identic`) |
 * | `colAlternate` | `ka` | `shifted`, `non-ignorable` (`noignore`) |
 * | `colCaseLevel` | `kc` | `yes` (`true`), `no` (`false`) |
 * | `colCaseFirst` | `kf` | `upper`, `lower`, `no` (`false`) |
 * | `colNumeric` | `kn` | `yes` (`true`), `no` (`false`) |
 * | `colNormalization` | `kk` | `yes` (`true`), `no` (`false`) |
 * | `colBackwards` | `kb` | `yes` (`true`), `no` (`false`) |
 * | `colReorder` | `kr` | scripts (4-letter codes, `grek`, `zzzz` for the others) and the groups `space`, `punct`, `symbol`, `currency`, `digit`, `-` between them |
 * | `kv` | `kv` | `space`, `punct`, `symbol`, `currency` |
 * | `collation` | `co` | a collation type |
 *
 * A BCP 47 key without a type is `true` (`en-u-kn`). In a tag the value of the `@` form
 * is taken too (`en-u-ks-primary`); in the `@` form the BCP 47 value is not. When a
 * keyword is given twice, the first value counts. ICU also refuses a `kr` list that names
 * a script or group twice, or two scripts that sort together (`hira-kana`), or `zzzz`
 * twice.
 *
 * The collation types that change an order in ICU 78 are `phonebook` (`phonebk`) of
 * `de`; `traditional` (`trad`) of `bn`, `es`, `fi`, `kn`, `sv`, and `vi`; `dictionary`
 * (`dict`) of `si`; `pinyin`, `stroke`, `zhuyin`, and `unihan` of `zh`; `unihan` of `ja`
 * and `ko`; `compat` of `ar`; `phonetic` of `ln`; `searchjl` of `ko`; `standard` of `zh`
 * (the root collation); and `search`, `emoji`, and `eor` of every locale. As in ICU, a
 * type a locale does not have (`de-u-co-trad`, `big5han`, `xyz`) is the locale's default
 * type, and `searchjl` falls back to `search` first.
 *
 * Where ICU reads a malformed name leniently (`en--u-kn`, a subtag longer than 8
 * characters, a singleton without subtags) or knows an irregular tag (`i-default`), the
 * name is rejected.
 *
 * # Backward accent order
 *
 * The backward accent setting (`fr_CA` or `kb`) also compares sort keys. This keeps
 * ordering transitive for strings consisting only of combining marks, including
 * U+1037, U+1038, and U+0E4D.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod blob;
mod ce;
mod data;
mod iter;
mod keys;
mod locales;
mod name;
mod norm;
mod scripts;
mod settings;
mod trie;
mod view;

use std::fmt;

use coordinator_types::{Error, ErrorCode, Result};

use crate::blob::{Target, blob};
use crate::data::CollationData;
use crate::settings::{BACKWARD_SECONDARY, CASE_LEVEL, CHECK_FCD, NUMERIC, Settings};

/**
 * A collator for one collation name: makes keys whose byte order defines the
 * locale's string order.
 *
 * Strings are UTF-8 bytes; invalid byte sequences sort as U+FFFD. `Send + Sync`, so one collator serves every thread that runs a statement.
 *
 * There is no comparison of two strings: a sort compares the keys of its rows.
 *
 * # Examples
 *
 * ```
 * use coordinator_collation::LocaleCollator;
 *
 * fn key(collator: &LocaleCollator, s: &str) -> Vec<u8> {
 *     let mut k = Vec::new();
 *     collator.write_sort_key(s.as_bytes(), &mut k);
 *     k
 * }
 *
 * let de = LocaleCollator::new("de")?;
 * assert!(key(&de, "ä") < key(&de, "b"));
 * let sv = LocaleCollator::new("sv")?;
 * assert!(key(&sv, "ä") > key(&sv, "z"));
 * # Ok::<(), coordinator_types::Error>(())
 * ```
 */
pub struct LocaleCollator {
    /** The collation name, as the statement wrote it. */
    name: Box<str>,
    /** The collation data of the locale and type, in the embedded data. */
    data: &'static CollationData,
    /** The settings of the collation, with the name's keywords applied. */
    settings: Settings,
}

impl LocaleCollator {
    /**
     * The collator for the collation name `name`, read (see the
     * crate docs): a collation locale (`de`, `sr_Latn_RS`, `en-US`, any ASCII case), with
     * the collation keywords of a BCP 47 `-u-` extension (`de-u-co-phonebk`,
     * `en-u-kn-ks-level1`) or of ICU's `@` form (`de@collation=phonebook`).
     *
     * The first collator of a locale and type reads its tailoring from the embedded data,
     * in place; later ones take about a microsecond.
     *
     * # Errors
     *
     * * `UNSUPPORTED_COLLATION_LOCALE` - the base name of `name` is not a collation
     *   locale (`de_DE`, `root`, `''`), `name` is malformed (`en@`, `en-u`), a collation
     *   keyword has a value it does not take (`en-u-ks-foo`, `en-u-kr-latn-latn`), or the
     *   collation type has no data (`ja-u-co-private-kana`), as the engine refuses them.
     * * `INTERNAL_ERROR` - the embedded data lacks what the locale needs, which the
     *   crate's tests rule out.
     *
     * # Examples
     *
     * ```
     * use coordinator_collation::LocaleCollator;
     * use coordinator_types::ErrorCode;
     *
     * assert_eq!(LocaleCollator::new("de-u-co-phonebk")?.name(), "de-u-co-phonebk");
     * let e = LocaleCollator::new("de_DE").unwrap_err();
     * assert_eq!(e.error_code(), ErrorCode::UnsupportedCollationLocale);
     * # Ok::<(), coordinator_types::Error>(())
     * ```
     */
    pub fn new(name: &str) -> Result<LocaleCollator> {
        let spec = name::parse(name)?;
        let unsupported = |why: &str| {
            Error::new(
                ErrorCode::UnsupportedCollationLocale,
                format!("unsupported collation locale: {name}: {why}"),
            )
        };
        let target = blob()
            .find(spec.base, spec.collation_type.as_deref())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InternalError,
                    format!("the collation data has no collation locale {}", spec.base),
                )
            })?;
        if target == Target::NoData {
            return Err(unsupported("the collation type has no data"));
        }
        let collation = data::collation(target).map_err(|e| {
            Error::new(
                ErrorCode::InternalError,
                format!("the collation data of {name} is malformed: {e}"),
            )
        })?;
        let data = collation.data();
        // The keywords in ICU's order: the attributes, then the reordering, then the
        // max variable group.
        let mut settings = collation.settings.clone();
        if let Some(strength) = spec.strength {
            settings.set_strength(strength);
        }
        if let Some(on) = spec.backwards {
            settings.set_flag(BACKWARD_SECONDARY, on);
        }
        if let Some(on) = spec.case_level {
            settings.set_flag(CASE_LEVEL, on);
        }
        if let Some(case_first) = spec.case_first {
            settings.set_case_first(case_first);
        }
        if let Some(shifted) = spec.shifted {
            settings.set_shifted(shifted);
        }
        if let Some(on) = spec.normalization {
            settings.set_flag(CHECK_FCD, on);
        }
        if let Some(on) = spec.numeric {
            settings.set_flag(NUMERIC, on);
        }
        if let Some(codes) = &spec.reorder {
            settings
                .set_reorder_codes(data, codes)
                .map_err(|e| unsupported(&format!("colReorder (kr): {e}")))?;
        }
        if let Some(group) = spec.max_variable {
            settings.set_max_variable(data, group);
        }
        Ok(LocaleCollator {
            name: name.into(),
            data,
            settings,
        })
    }

    /** The collation name, as it was given to [`LocaleCollator::new`]. */
    pub fn name(&self) -> &str {
        &self.name
    }

    /**
     * Append the sort key of the string `s` to `out`. The keys of two strings compare
     * byte by byte as the collation orders the strings: strings it does not tell apart
     * (`'a'` and `'A'` at strength `level1`) have equal keys. A key is about one and a
     * half times as long as its string.
     */
    pub fn write_sort_key(&self, s: &[u8], out: &mut Vec<u8>) {
        keys::write_sort_key(self.data, &self.settings, s, out);
    }
}

/**
 * Check that `name` is a collation name a [`LocaleCollator`] can be made for: the checks
 * of [`LocaleCollator::new`]. The parser checks every `COLLATE 'locale'` with it, as
 * The engine checks the name before it resolves anything else in the query. It reads the
 * collation data of the locale, since whether a `kr` list is valid depends on it.
 *
 * # Errors
 *
 * `UNSUPPORTED_COLLATION_LOCALE` and `INTERNAL_ERROR`, as [`LocaleCollator::new`] raises
 * them.
 *
 * # Examples
 *
 * ```
 * use coordinator_collation::check_name;
 * use coordinator_types::ErrorCode;
 *
 * assert!(check_name("de-u-co-phonebk").is_ok());
 * assert!(check_name("fr_CA-u-kb").is_ok());
 * assert_eq!(check_name("xx").unwrap_err().error_code(), ErrorCode::UnsupportedCollationLocale);
 * assert_eq!(check_name("en-u-kr-hira-kana").unwrap_err().error_code(), ErrorCode::UnsupportedCollationLocale);
 * ```
 */
pub fn check_name(name: &str) -> Result<()> {
    LocaleCollator::new(name).map(drop)
}

impl coordinator_types::TextCollator for LocaleCollator {
    fn name(&self) -> &str {
        self.name()
    }

    fn write_sort_key(&self, bytes: &[u8], out: &mut Vec<u8>) {
        LocaleCollator::write_sort_key(self, bytes, out);
    }
}

/**
 * Validate `name` and intern a [`coordinator_types::Collation`] handle for it in the
 * process-global registry.
 *
 * # Errors
 *
 * `UNSUPPORTED_COLLATION_LOCALE` and `INTERNAL_ERROR`, as [`LocaleCollator::new`] raises
 * them.
 */
pub fn intern(name: &str) -> Result<coordinator_types::Collation> {
    coordinator_types::intern_collator(name, |n| Ok(std::sync::Arc::new(LocaleCollator::new(n)?)))
}

impl fmt::Debug for LocaleCollator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocaleCollator")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::LocaleCollator;

    fn key(c: &LocaleCollator, s: &[u8]) -> Vec<u8> {
        let mut k = Vec::new();
        c.write_sort_key(s, &mut k);
        k
    }

    /** `words` sorted by their keys under `name`, ties in the order given. */
    fn sorted(name: &str, words: &[&str]) -> Vec<String> {
        let c = LocaleCollator::new(name).unwrap();
        let mut keyed: Vec<(Vec<u8>, &str)> =
            words.iter().map(|w| (key(&c, w.as_bytes()), *w)).collect();
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        keyed.iter().map(|(_, w)| w.to_string()).collect()
    }

    #[test]
    fn every_collation_locale_has_a_collator() {
        for &name in super::locales::LOCALES {
            LocaleCollator::new(name).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    #[test]
    fn a_locale_tailors_the_order() {
        let words = ["b", "A", "a", "ä", "z"];
        assert_eq!(sorted("de", &words), ["a", "A", "ä", "b", "z"]);
        assert_eq!(sorted("sv", &words), ["a", "A", "b", "z", "ä"]);
        assert_eq!(sorted("en-u-kf-upper", &words), ["A", "a", "ä", "b", "z"]);
        assert_eq!(sorted("en-u-kn", &["10", "9", "a"]), ["9", "10", "a"]);
        assert_eq!(
            sorted("de@collation=phonebook", &["af", "ä", "ab"]),
            ["ab", "ä", "af"]
        );
    }

    #[test]
    fn a_contraction_goes_on_past_a_combining_mark() {
        // KA, VIRAMA, SSA is one letter after LLA in Marathi, and three in Hindi.
        let words = ["क", "ख", "ळ", "क्ष"];
        assert_eq!(sorted("mr", &words), ["क", "ख", "ळ", "क्ष"]);
        assert_eq!(sorted("hi", &words), ["क", "क्ष", "ख", "ळ"]);
    }

    #[test]
    fn bytes_that_are_not_utf8_sort_as_the_replacement_character() {
        let c = LocaleCollator::new("en").unwrap();
        assert_eq!(key(&c, b"a\xff"), key(&c, "a\u{fffd}".as_bytes()));
        assert!(key(&c, b"") < key(&c, b"a"));
    }

    #[test]
    fn a_collator_is_shared_across_threads() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<LocaleCollator>();
    }
}
