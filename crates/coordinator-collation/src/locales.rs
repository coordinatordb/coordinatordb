/*!
 * The collation locales: the locales a `COLLATE 'locale'` may name.
 */

/**
 * The base names of the collation locales, in ASCII order: ICU 78's
 * `ucol_getAvailable()`. The engine validates collation names against this list and
 * exposes it through `system.collations`. Names match without regard to ASCII case, so
 * `en_us` and `EN_US` name `en_US`.
 *
 * `data/generate.sh` prints the locale list from the configured reference catalog.
 * The list must match the ICU release of the embedded data.
 */
pub(crate) const LOCALES: &[&str] = &[
    "af",
    "am",
    "ar",
    "ar_SA",
    "as",
    "az",
    "be",
    "bg",
    "blo",
    "bn",
    "bo",
    "br",
    "bs",
    "bs_Cyrl",
    "ca",
    "ceb",
    "chr",
    "cs",
    "cy",
    "da",
    "de",
    "de_AT",
    "dsb",
    "dz",
    "ee",
    "el",
    "en",
    "en_US",
    "en_US_POSIX",
    "eo",
    "es",
    "et",
    "fa",
    "fa_AF",
    "ff",
    "ff_Adlm",
    "fi",
    "fil",
    "fo",
    "fr",
    "fr_CA",
    "fy",
    "ga",
    "gl",
    "gu",
    "ha",
    "haw",
    "he",
    "he_IL",
    "hi",
    "hr",
    "hsb",
    "hu",
    "hy",
    "id",
    "id_ID",
    "ig",
    "is",
    "it",
    "ja",
    "ka",
    "kk",
    "kk_Arab",
    "kl",
    "km",
    "kn",
    "ko",
    "kok",
    "ku",
    "ky",
    "lb",
    "lij",
    "lkt",
    "ln",
    "lo",
    "lt",
    "lv",
    "mk",
    "ml",
    "mn",
    "mr",
    "ms",
    "mt",
    "my",
    "nb",
    "nb_NO",
    "ne",
    "nl",
    "nn",
    "no",
    "nso",
    "om",
    "or",
    "pa",
    "pa_Guru",
    "pa_Guru_IN",
    "pl",
    "ps",
    "pt",
    "ro",
    "ru",
    "sa",
    "se",
    "si",
    "sk",
    "sl",
    "smn",
    "sq",
    "sr",
    "sr_Cyrl",
    "sr_Cyrl_BA",
    "sr_Cyrl_ME",
    "sr_Cyrl_RS",
    "sr_Latn",
    "sr_Latn_BA",
    "sr_Latn_RS",
    "st",
    "sv",
    "sw",
    "ta",
    "te",
    "th",
    "tk",
    "tn",
    "to",
    "tr",
    "ug",
    "uk",
    "ur",
    "uz",
    "vi",
    "wae",
    "wo",
    "xh",
    "yi",
    "yo",
    "zh",
    "zh_Hans",
    "zh_Hans_CN",
    "zh_Hans_SG",
    "zh_Hant",
    "zh_Hant_HK",
    "zh_Hant_MO",
    "zh_Hant_TW",
    "zu",
];

/**
 * The collation locale whose base name is `base`, without regard to ASCII case; `None`
 * when there is none.
 */
pub(crate) fn find(base: &str) -> Option<&'static str> {
    LOCALES
        .iter()
        .copied()
        .find(|name| name.eq_ignore_ascii_case(base))
}

#[cfg(test)]
mod tests {
    use super::{LOCALES, find};

    #[test]
    fn the_list_is_sorted_and_has_icu_78s_145_locales() {
        assert_eq!(LOCALES.len(), 145);
        assert!(LOCALES.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn a_base_name_is_found_without_regard_to_case() {
        assert_eq!(find("en_us_posix"), Some("en_US_POSIX"));
        assert_eq!(find("ZH_HANT"), Some("zh_Hant"));
        assert_eq!(find("de_DE"), None);
        assert_eq!(find(""), None);
    }
}
