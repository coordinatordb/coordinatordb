/*!
 * The grammar of a collation name with ICU: the forms, keywords,
 * and values the crate docs list, read into a [`Spec`].
 */

use coordinator_types::{Error, ErrorCode, Result};

use crate::data::REORDER_CODE_FIRST;
use crate::locales;
use crate::scripts::SCRIPT_NAMES;
use crate::settings::{CaseFirst, IDENTICAL, PRIMARY, QUATERNARY, SECONDARY, TERTIARY};

/** `USCRIPT_CODE_LIMIT` of ICU 78: `colReorder` takes this many codes and 5 more. */
const SCRIPT_CODE_LIMIT: usize = 213;
/** The longest collation type ICU reads (`CollationLoader` keeps 15 characters). */
const MAX_TYPE_LENGTH: usize = 15;

/**
 * What a collation name asks for: the collation locale and the settings its keywords
 * give. A `None` setting is the collation's own.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spec {
    /** The collation locale, as [`locales::LOCALES`] spells it (`sr_Latn_RS`). */
    pub(crate) base: &'static str,
    /** `collation` / `co`: the type as ICU names it (`phonebook`); `None` for the default. */
    pub(crate) collation_type: Option<String>,
    /** `colStrength` / `ks`: [`PRIMARY`] to [`IDENTICAL`]. */
    pub(crate) strength: Option<u32>,
    /** `colBackwards` / `kb`. */
    pub(crate) backwards: Option<bool>,
    /** `colCaseLevel` / `kc`. */
    pub(crate) case_level: Option<bool>,
    /** `colCaseFirst` / `kf`. */
    pub(crate) case_first: Option<CaseFirst>,
    /** `colAlternate` / `ka`: whether variable characters are shifted. */
    pub(crate) shifted: Option<bool>,
    /** `colNormalization` / `kk`. */
    pub(crate) normalization: Option<bool>,
    /** `colNumeric` / `kn`. */
    pub(crate) numeric: Option<bool>,
    /** `colReorder` / `kr`: `UScriptCode`s and reorder codes (`0x1000` `space` on). */
    pub(crate) reorder: Option<Vec<i32>>,
    /** `kv`: the last variable group, 0 `space` to 3 `currency`. */
    pub(crate) max_variable: Option<u32>,
}

/**
 * Read the collation name `name`.
 *
 * # Errors
 *
 * `UNSUPPORTED_COLLATION_LOCALE` - the base name of `name` is not a collation locale
 * (`de_DE`, `root`, `''`), `name` is not well formed in its form (`en@`, `en-u`,
 * `en-u-kn-123456789`), or a collation keyword has a value it does not take
 * (`en-u-ks-foo`, `en@colStrength=level1`, `en-u-kr-others`), is ICU's deprecated
 * `colHiraganaQuaternary` (`kh`) or `variableTop` (`vt`), or is a collation type longer
 * than ICU reads.
 *
 * # Examples
 *
 * ```ignore
 * let spec = parse("de-u-co-phonebk-ks-level1")?;
 * assert_eq!(spec.collation_type.as_deref(), Some("phonebook"));
 * ```
 */
pub(crate) fn parse(name: &str) -> Result<Spec> {
    let lower = name.to_ascii_lowercase();
    let unsupported = || {
        Error::new(
            ErrorCode::UnsupportedCollationLocale,
            format!("unsupported collation locale: {name}"),
        )
    };
    let (base, keywords) = if let Some((base, list)) = lower.split_once('@') {
        (
            base.replace('-', "_"),
            legacy_keywords(list).ok_or_else(unsupported)?,
        )
    } else if lower.split(['-', '_']).any(|subtag| subtag.len() == 1) {
        language_tag(&lower).ok_or_else(unsupported)?
    } else {
        (lower.replace('-', "_"), Vec::new())
    };
    let base = locales::find(&base).ok_or_else(unsupported)?;
    let mut spec = Spec {
        base,
        collation_type: None,
        strength: None,
        backwards: None,
        case_level: None,
        case_first: None,
        shifted: None,
        normalization: None,
        numeric: None,
        reorder: None,
        max_variable: None,
    };
    let mut seen: Vec<&str> = Vec::with_capacity(keywords.len());
    for (key, value) in &keywords {
        if seen.contains(&key.as_str()) {
            continue;
        }
        seen.push(key);
        if !apply(&mut spec, key, value) {
            return Err(Error::new(
                ErrorCode::UnsupportedCollationLocale,
                format!(
                    "unsupported collation locale: {name}: {} does not take the value {value}",
                    keyword_name(key)
                ),
            ));
        }
    }
    Ok(spec)
}

/** The collation keyword `key` (an `@`-form name) as messages name it: `colStrength (ks)`. */
fn keyword_name(key: &str) -> &str {
    match key {
        "colstrength" => "colStrength (ks)",
        "colalternate" => "colAlternate (ka)",
        "colcaselevel" => "colCaseLevel (kc)",
        "colcasefirst" => "colCaseFirst (kf)",
        "colnumeric" => "colNumeric (kn)",
        "colnormalization" => "colNormalization (kk)",
        "colbackwards" => "colBackwards (kb)",
        "colreorder" => "colReorder (kr)",
        "colhiraganaquaternary" => "colHiraganaQuaternary (kh)",
        "variabletop" => "variableTop (vt)",
        "collation" => "collation (co)",
        other => other,
    }
}

/**
 * Apply the collation keyword `key` (an `@`-form name, lowercase) with the value `value`
 * (lowercase) to `spec`, as ICU's `Collator::setAttributesFromKeywords` and
 * `CollationLoader` read them; `false` when the keyword does not take the value. A
 * keyword that is no collation keyword is ignored.
 */
fn apply(spec: &mut Spec, key: &str, value: &str) -> bool {
    /** `yes` and `no`. */
    fn switch(value: &str) -> Option<bool> {
        match value {
            "yes" => Some(true),
            "no" => Some(false),
            _ => None,
        }
    }
    match key {
        "colstrength" => {
            spec.strength = match value {
                "primary" => Some(PRIMARY),
                "secondary" => Some(SECONDARY),
                "tertiary" => Some(TERTIARY),
                "quaternary" => Some(QUATERNARY),
                "identical" => Some(IDENTICAL),
                _ => return false,
            };
        }
        "colbackwards" => {
            spec.backwards = switch(value);
            return spec.backwards.is_some();
        }
        "colcaselevel" => {
            spec.case_level = switch(value);
            return spec.case_level.is_some();
        }
        "colcasefirst" => {
            spec.case_first = match value {
                "upper" => Some(CaseFirst::Upper),
                "lower" => Some(CaseFirst::Lower),
                "no" => Some(CaseFirst::Off),
                _ => return false,
            };
        }
        "colalternate" => {
            spec.shifted = match value {
                "shifted" => Some(true),
                "non-ignorable" => Some(false),
                _ => return false,
            };
        }
        "colnormalization" => {
            spec.normalization = switch(value);
            return spec.normalization.is_some();
        }
        "colnumeric" => {
            spec.numeric = switch(value);
            return spec.numeric.is_some();
        }
        "colreorder" => {
            spec.reorder = reorder_codes(value);
            return spec.reorder.is_some();
        }
        "kv" => {
            // A reorder group, but `digit` is no variable group.
            spec.max_variable = match reorder_group(value) {
                Some(code) if code < REORDER_CODE_FIRST + 4 => {
                    Some((code - REORDER_CODE_FIRST) as u32)
                }
                _ => return false,
            };
        }
        "collation" => {
            if value.len() > MAX_TYPE_LENGTH {
                return false;
            }
            // `default` asks for the default type, as no type does.
            spec.collation_type = (value != "default").then(|| value.to_string());
        }
        // ICU refuses these deprecated keywords whatever their value.
        "colhiraganaquaternary" | "variabletop" => return false,
        _ => {}
    }
    true
}

/**
 * The codes of the `colReorder` value `value`, `-` between them: a script (a 4-letter
 * name of a Script value, `grek`, `zzzz`) or a reorder group (`space`, `punct`,
 * `symbol`, `currency`, `digit`); `None` for any other name (`others`, `latin`) or more
 * codes than ICU takes.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(reorder_codes("grek-latn-digit"), Some(vec![14, 25, 0x1004]));
 * ```
 */
fn reorder_codes(value: &str) -> Option<Vec<i32>> {
    let mut codes = Vec::new();
    for name in value.split('-') {
        if codes.len() == SCRIPT_CODE_LIMIT + 5 {
            return None;
        }
        // ICU takes 4-character script names only, and no long names of groups.
        codes.push(if name.len() == 4 {
            script_code(name)?
        } else {
            reorder_group(name)?
        });
    }
    Some(codes)
}

/**
 * The `UScriptCode` of the Script value named `name`, as `u_getPropertyValueEnum` matches
 * names: without regard to ASCII case, `-`, `_`, and ASCII white space.
 */
fn script_code(name: &str) -> Option<i32> {
    let loose: String = name
        .bytes()
        .filter(|&b| !matches!(b, b'-' | b'_' | b' ' | b'\t'..=b'\r'))
        .map(|b| char::from(b.to_ascii_lowercase()))
        .collect();
    let i = SCRIPT_NAMES
        .binary_search_by(|&(n, _)| n.cmp(loose.as_str()))
        .ok()?;
    Some(i32::from(SCRIPT_NAMES[i].1))
}

/**
 * `getReorderCode`: the reorder code of a group, `space` (`0x1000`) to `digit`; ICU takes
 * no `others` for `Zzzz`.
 */
fn reorder_group(name: &str) -> Option<i32> {
    let i = ["space", "punct", "symbol", "currency", "digit"]
        .iter()
        .position(|&g| g == name)?;
    Some(REORDER_CODE_FIRST + i as i32)
}

/**
 * The keywords of the `@` form, `key=value;key=value`, as lowercase (key, value)
 * pairs; `None` when `list` is not such a list. Spaces around a key or a value do not
 * count, and an empty item (`en@colNumeric=yes;`) is skipped, as ICU reads it.
 */
fn legacy_keywords(list: &str) -> Option<Vec<(String, String)>> {
    let mut keywords = Vec::new();
    for item in list
        .split(';')
        .map(str::trim)
        .filter(|item| !item.is_empty())
    {
        let (key, value) = item.split_once('=')?;
        let (key, value) = (key.trim(), value.trim());
        if key.is_empty() || value.is_empty() {
            return None;
        }
        keywords.push((key.to_string(), value.to_string()));
    }
    (!keywords.is_empty()).then_some(keywords)
}

/**
 * The base name and the collation keywords (as `@`-form names and values) of the BCP 47
 * language tag `tag` (lowercase; `-` or `_` between subtags); `None` when `tag` is not
 * a well-formed tag.
 *
 * The tag is `language[-script][-region](-variant)*(-singleton(-subtag)+)*[-x(-subtag)+]`.
 * Only the `-u-` extension holds collation keywords; the others are ignored.
 */
fn language_tag(tag: &str) -> Option<(String, Vec<(String, String)>)> {
    let alpha = |s: &str| s.bytes().all(|b| b.is_ascii_alphabetic());
    let alnum = |s: &str| s.bytes().all(|b| b.is_ascii_alphanumeric());
    let mut subtags = tag.split(['-', '_']).peekable();
    let language = subtags.next()?;
    if !(matches!(language.len(), 2 | 3 | 5..=8) && alpha(language)) {
        return None;
    }
    let mut base = language.to_string();
    let push = |base: &mut String, subtag: &str| {
        base.push('_');
        base.push_str(subtag);
    };
    if let Some(&script) = subtags.peek()
        && script.len() == 4
        && alpha(script)
    {
        push(&mut base, script);
        subtags.next();
    }
    if let Some(&region) = subtags.peek()
        && ((region.len() == 2 && alpha(region))
            || (region.len() == 3 && region.bytes().all(|b| b.is_ascii_digit())))
    {
        push(&mut base, region);
        subtags.next();
    }
    while let Some(&variant) = subtags.peek()
        && alnum(variant)
        && (matches!(variant.len(), 5..=8)
            || (variant.len() == 4 && variant.as_bytes()[0].is_ascii_digit()))
    {
        push(&mut base, variant);
        subtags.next();
    }
    let mut keywords = Vec::new();
    let mut singletons = Vec::new();
    while let Some(singleton) = subtags.next() {
        if singleton.len() != 1 || !alnum(singleton) || singletons.contains(&singleton) {
            return None;
        }
        singletons.push(singleton);
        if singleton == "x" {
            // Private use runs to the end of the tag; its subtags are 1 to 8 characters.
            let private: Vec<&str> = subtags.by_ref().collect();
            if private.is_empty()
                || !private
                    .iter()
                    .all(|s| (1..=8).contains(&s.len()) && alnum(s))
            {
                return None;
            }
            break;
        }
        let mut body = Vec::new();
        while let Some(&subtag) = subtags.peek()
            && subtag.len() >= 2
        {
            if subtag.len() > 8 || !alnum(subtag) {
                return None;
            }
            body.push(subtag);
            subtags.next();
        }
        if body.is_empty() {
            return None;
        }
        if singleton == "u" {
            keywords = unicode_keywords(&body)?;
        }
    }
    Some((base, keywords))
}

/**
 * The collation keywords of the subtags of a `-u-` extension, `[attribute...] (key
 * [type...])...`, translated to `@`-form names and values; `None` when a key is not
 * well formed. The attributes and the keys that are not collation keywords are dropped.
 */
fn unicode_keywords(body: &[&str]) -> Option<Vec<(String, String)>> {
    let mut keywords = Vec::new();
    // Attributes (3 to 8 characters) come before the first key (2 characters).
    let mut i = body.iter().position(|s| s.len() == 2).unwrap_or(body.len());
    while i < body.len() {
        let key = body[i];
        if !key.as_bytes()[1].is_ascii_alphabetic() {
            return None;
        }
        let end = body[i + 1..]
            .iter()
            .position(|s| s.len() == 2)
            .map_or(body.len(), |n| i + 1 + n);
        let types = body[i + 1..end].join("-");
        i = end;
        let key = match key {
            "ks" => "colstrength",
            "ka" => "colalternate",
            "kc" => "colcaselevel",
            "kf" => "colcasefirst",
            "kn" => "colnumeric",
            "kk" => "colnormalization",
            "kb" => "colbackwards",
            "kr" => "colreorder",
            "kh" => "colhiraganaquaternary",
            "vt" => "variabletop",
            "kv" => "kv",
            "co" => "collation",
            _ => continue,
        };
        let value = match types.as_str() {
            // A key without a type is `true`.
            "" | "true" => "yes",
            "false" => "no",
            "level1" => "primary",
            "level2" => "secondary",
            "level3" => "tertiary",
            "level4" => "quaternary",
            "identic" => "identical",
            "noignore" => "non-ignorable",
            "phonebk" => "phonebook",
            "trad" => "traditional",
            "dict" => "dictionary",
            "gb2312" => "gb2312han",
            other => other,
        };
        keywords.push((key.to_string(), value.to_string()));
    }
    Some(keywords)
}

#[cfg(test)]
mod tests {
    use super::{Spec, parse};
    use crate::settings::{CaseFirst, IDENTICAL, PRIMARY};
    use coordinator_types::ErrorCode;

    fn spec(name: &str) -> Spec {
        parse(name).unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    fn code(name: &str) -> ErrorCode {
        parse(name).expect_err(name).error_code()
    }

    #[test]
    fn a_locale_id_is_matched_without_regard_to_case_and_separator() {
        for (name, base) in [
            ("en", "en"),
            ("EN_us", "en_US"),
            ("en-US", "en_US"),
            ("sr-latn-rs", "sr_Latn_RS"),
            ("zh_Hant_TW", "zh_Hant_TW"),
            ("en_US_POSIX", "en_US_POSIX"),
        ] {
            assert_eq!(spec(name).base, base, "{name}");
        }
        for name in [
            "de_DE",
            "en_GB",
            "zh-TW",
            "root",
            "und",
            "",
            " en",
            "en ",
            "en_us.utf-8",
            "en-latn",
        ] {
            assert_eq!(code(name), ErrorCode::UnsupportedCollationLocale, "{name}");
        }
    }

    #[test]
    fn a_language_tag_gives_its_u_keywords() {
        let s = spec("de-u-co-phonebk-ks-level1-kn");
        assert_eq!(s.base, "de");
        assert_eq!(s.collation_type.as_deref(), Some("phonebook"));
        assert_eq!(s.strength, Some(PRIMARY));
        assert_eq!(s.numeric, Some(true));
        let s = spec("en-US-POSIX-u-ka-shifted-kv-space-kc-kf-upper-kb-kk-false");
        assert_eq!(s.base, "en_US_POSIX");
        assert_eq!(s.shifted, Some(true));
        assert_eq!(s.max_variable, Some(0));
        assert_eq!(s.case_level, Some(true));
        assert_eq!(s.case_first, Some(CaseFirst::Upper));
        assert_eq!(s.backwards, Some(true));
        assert_eq!(s.normalization, Some(false));
        // `_` separates subtags too, and the `@` form's values are taken.
        assert_eq!(spec("en_u_kn").numeric, Some(true));
        assert_eq!(spec("en-u-ks-identic").strength, Some(IDENTICAL));
        assert_eq!(spec("en-u-kf-false").case_first, Some(CaseFirst::Off));
        assert_eq!(
            spec("ko-u-co-searchjl").collation_type.as_deref(),
            Some("searchjl")
        );
    }

    #[test]
    fn reorder_codes_are_scripts_and_groups() {
        assert_eq!(
            spec("en-u-kr-grek-latn-digit").reorder,
            Some(vec![14, 25, 0x1004])
        );
        assert_eq!(
            spec("en@colReorder=Zzzz-SPACE").reorder,
            Some(vec![103, 0x1000])
        );
        // Any alias of 4 characters, as ICU matches property value names.
        assert_eq!(spec("en-u-kr-thai").reorder, Some(vec![38]));
        assert_eq!(spec("en-u-kr-hira-kana").reorder, Some(vec![20, 22]));
        for name in [
            "en-u-kr-others",
            "en-u-kr-latin",
            "en-u-kr-xxxx",
            "en-u-kr-latn-foo",
            "en@colreorder=latn-",
        ] {
            assert_eq!(code(name), ErrorCode::UnsupportedCollationLocale, "{name}");
        }
        let many = vec!["latn"; 218].join("-");
        assert_eq!(
            spec(&format!("en@colReorder={many}"))
                .reorder
                .map(|c| c.len()),
            Some(218)
        );
        assert_eq!(
            code(&format!("en@colReorder={many}-grek")),
            ErrorCode::UnsupportedCollationLocale
        );
    }

    #[test]
    fn other_keywords_extensions_and_attributes_are_ignored() {
        for name in [
            "en-u-nu-arab",
            "en-u-ab-cd",
            "en-x-foo",
            "en-t-ru",
            "en@collation=default",
        ] {
            assert_eq!(spec(name), spec("en"), "{name}");
        }
        assert_eq!(spec("en-u-foo-kn").numeric, Some(true));
        assert_eq!(spec("en-a-foo-u-kn").numeric, Some(true));
        assert_eq!(spec("en-x-u-kn"), spec("en"));
    }

    #[test]
    fn the_first_of_a_repeated_keyword_counts() {
        assert_eq!(spec("en-u-kn-true-kn-false").numeric, Some(true));
        assert_eq!(spec("en@colnumeric=no;colnumeric=yes").numeric, Some(false));
    }

    #[test]
    fn the_at_form_takes_its_own_names_only() {
        let s = spec("EN@COLNUMERIC=YES; colStrength = primary ;");
        assert_eq!(s.numeric, Some(true));
        assert_eq!(s.strength, Some(PRIMARY));
        assert_eq!(
            spec("de@collation=phonebook").collation_type.as_deref(),
            Some("phonebook")
        );
        // A BCP 47 key or type is no keyword of this form.
        assert_eq!(spec("en@kf=upper"), spec("en"));
        assert_eq!(
            spec("de@collation=phonebk").collation_type.as_deref(),
            Some("phonebk")
        );
        for name in [
            "en@colstrength=level1",
            "en@colnumeric=true",
            "en@",
            "en@x",
            "en@=x",
            "en@colstrength=",
        ] {
            assert_eq!(code(name), ErrorCode::UnsupportedCollationLocale, "{name}");
        }
    }

    #[test]
    fn a_value_a_keyword_does_not_take_is_refused() {
        for name in [
            "en-u-ks-foo",
            "en-u-ks",
            "en-u-kn-maybe",
            "en-u-kf",
            "en-u-kf-true",
            "en-u-kf-off",
            "en-u-kv-digit",
            "en-u-kh-true",
            "en-u-vt-0061",
            "en-u-kr-foo",
            "en-u-kb-maybe",
            "en-u-kn-true-attr",
            "en@collation=abcdefghijklmnop",
        ] {
            assert_eq!(code(name), ErrorCode::UnsupportedCollationLocale, "{name}");
        }
        assert_eq!(
            spec("en@collation=abcdefghijklmno")
                .collation_type
                .as_deref(),
            Some("abcdefghijklmno")
        );
    }

    #[test]
    fn a_malformed_tag_is_refused() {
        for name in [
            "en-u",
            "en--u-kn",
            "en-u-kn-123456789",
            "en-u-kn-u-kf-upper",
            "en-u-ka-non-ignorable",
            "i-default",
            "en-x",
        ] {
            assert_eq!(code(name), ErrorCode::UnsupportedCollationLocale, "{name}");
        }
    }
}
