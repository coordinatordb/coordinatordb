/*!
 * Locale collation checked against the reference engine (26.8) itself.
 *
 * `tests/golden/collations.tsv` holds, for each collation name of `collations.cases`,
 * the order the engine sorts the words of `corpus.txt` in under
 * `ORDER BY w COLLATE 'name'` (the 1-based positions of the words, ties broken by
 * position), or the error it raises. `collations_stress.tsv` holds the same for the
 * names of `collations_stress.cases` and the strings of `stress.txt`.
 * `crates/coordinator-types/tests/golden/gen.sh` writes both from the reference server;
 * cargo never runs the script.
 *
 * The corpus covers the letters, digraphs, and scripts the locales tailor, case and
 * accents, digits and long numbers, spaces, punctuation, symbols, Hangul syllables and
 * jamo, kana, Han of the extensions, and emoji sequences; text not in FCD form, Tibetan
 * composite vowels, the contractions that go on past a combining mark (Marathi `क्ष`,
 * Tibetan `པུས`), U+0000, unassigned code points, and ill-formed UTF-8. The stress
 * strings are 1000 deterministic random strings over the code points the collation
 * iterator treats specially, ill-formed UTF-8 among them.
 */

mod support;

use coordinator_collation::LocaleCollator;
use support::corpus;

/**
 * The 1-based positions of `words` in the order `collator`'s sort keys put them in,
 * ties broken by position, as the golden file lists them.
 */
fn order(collator: &LocaleCollator, words: &[Vec<u8>]) -> String {
    let keys: Vec<Vec<u8>> = words
        .iter()
        .map(|w| {
            let mut key = Vec::new();
            collator.write_sort_key(w, &mut key);
            key
        })
        .collect();
    let mut by_key: Vec<usize> = (0..words.len()).collect();
    by_key.sort_by(|&a, &b| keys[a].cmp(&keys[b]).then(a.cmp(&b)));
    by_key
        .iter()
        .map(|i| (i + 1).to_string())
        .collect::<Vec<_>>()
        .join(",")
}

/**
 * Checks every line of the golden file `golden`, `name<TAB>result`, against the order
 * the collator of `name` gives `words`.
 *
 * # Returns
 *
 * The number of names checked.
 *
 * # Panics
 *
 * When a name sorts or fails otherwise than in the engine; the message lists them all.
 */
fn check(golden: &str, words: &[Vec<u8>]) -> usize {
    let mut failures = Vec::new();
    let mut checked = 0;
    for (n, line) in golden.lines().enumerate() {
        let (name, expected) = line
            .split_once('\t')
            .unwrap_or_else(|| panic!("line {}: no result", n + 1));
        let got = LocaleCollator::new(name);
        let failure = if let Some(error) = expected.strip_prefix('!') {
            match got {
                Err(e) if e.error_code().name() == error => None,
                other => Some(format!("expected {error}, got {other:?}")),
            }
        } else {
            match got {
                Ok(collator) => {
                    let ours = order(&collator, words);
                    (ours != expected).then(|| first_difference(&ours, expected, words))
                }
                Err(e) => Some(format!("the reference sorts, the collator fails: {e}")),
            }
        };
        if let Some(failure) = failure {
            failures.push(format!("{name}: {failure}"));
        }
        checked += 1;
    }
    assert!(
        failures.is_empty(),
        "{} of {checked} names differ from the reference:\n{}",
        failures.len(),
        failures.join("\n")
    );
    checked
}

#[test]
fn every_name_sorts_or_fails_as_in_reference() {
    let words = corpus(include_str!("golden/corpus.txt"));
    assert_eq!(check(include_str!("golden/collations.tsv"), &words), 425);
}

#[test]
fn random_text_sorts_as_in_reference() {
    let strings = corpus(include_str!("golden/stress.txt"));
    assert_eq!(strings.len(), 1000);
    assert_eq!(
        check(include_str!("golden/collations_stress.tsv"), &strings),
        16
    );
}

/** Where the order `ours` first differs from the reference's `theirs`, with the words there. */
fn first_difference(ours: &str, theirs: &str, words: &[Vec<u8>]) -> String {
    let word = |p: &str| {
        p.parse::<usize>()
            .ok()
            .and_then(|p| words.get(p - 1))
            .map_or("?".into(), |w| String::from_utf8_lossy(w).into_owned())
    };
    let (ours, theirs): (Vec<&str>, Vec<&str>) =
        (ours.split(',').collect(), theirs.split(',').collect());
    let k = ours
        .iter()
        .zip(&theirs)
        .position(|(a, b)| a != b)
        .unwrap_or(ours.len().min(theirs.len()));
    let around = |order: &[&str]| {
        order[k..(k + 4).min(order.len())]
            .iter()
            .map(|p| word(p))
            .collect::<Vec<_>>()
            .join(" ")
    };
    format!(
        "at {k}: ours {} | the reference {}",
        around(&ours),
        around(&theirs)
    )
}
