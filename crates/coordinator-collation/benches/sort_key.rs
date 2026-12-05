/*!
 * Sort keys under several collation names: run it with
 * `cargo bench -p coordinator-collation`.
 *
 * Two inputs: the words of the golden corpus (`tests/golden/corpus.txt`: mostly short
 * words of many scripts, with accents, digits, Hangul, kana, Han, and emoji, and some
 * long ones, long numbers, text not in FCD form, and ill-formed UTF-8) and ASCII names
 * of about twenty bytes (`Customer 1234 Smith`), the text a typical
 * `ORDER BY name COLLATE` sorts. For each name the report gives the nanoseconds per key and the average key
 * length in bytes; a name the collator refuses is reported as such.
 *
 * std-only, like the workspace: timing is `Instant`, the best of several passes.
 */

use std::hint::black_box;
use std::time::Instant;

use coordinator_collation::LocaleCollator;

#[path = "../tests/support/mod.rs"]
mod support;

/** Keys per pass. */
const KEYS: usize = 200_000;

/** Passes per measurement; the fastest counts. */
const PASSES: usize = 5;

/** The collation names measured: the root order, tailorings, and the keywords. */
const NAMES: &[&str] = &[
    "en",
    "de",
    "fr_CA",
    "ja",
    "zh",
    "ko",
    "ko-u-co-search",
    "en-u-ka-shifted",
    "en-u-ks-identic",
    "en-u-kn",
    "en-u-kr-grek-latn",
];

/** The nanoseconds per key of the fastest of [`PASSES`] runs of `pass` over [`KEYS`] keys. */
fn per_key(mut pass: impl FnMut()) -> f64 {
    (0..PASSES)
        .map(|_| {
            let start = Instant::now();
            pass();
            start.elapsed().as_nanos() as f64 / KEYS as f64
        })
        .fold(f64::INFINITY, f64::min)
}

/** [`KEYS`] strings, `words` repeated in order. */
fn repeat(words: &[Vec<u8>]) -> Vec<Vec<u8>> {
    words.iter().cycle().take(KEYS).cloned().collect()
}

fn main() {
    let corpus = support::corpus(include_str!("../tests/golden/corpus.txt"));
    let inputs = [
        ("corpus", repeat(&corpus)),
        (
            "ascii",
            (0..KEYS)
                .map(|i| format!("Customer {} Smith", i * 7919 % 100_000).into_bytes())
                .collect(),
        ),
    ];
    println!(
        "{:<20} {:<8} {:>9} {:>11}",
        "name", "input", "ns/key", "key bytes"
    );
    for name in NAMES {
        let collator = match LocaleCollator::new(name) {
            Ok(collator) => collator,
            Err(e) => {
                println!("{name:<20} refused: {}", e.message());
                continue;
            }
        };
        for (input, strings) in &inputs {
            let mut key = Vec::with_capacity(128);
            let mut bytes = 0;
            let ns = per_key(|| {
                bytes = 0;
                for s in strings {
                    key.clear();
                    collator.write_sort_key(s, &mut key);
                    bytes += key.len();
                    black_box(&key);
                }
            });
            println!(
                "{name:<20} {input:<8} {ns:>9.1} {:>11.1}",
                bytes as f64 / KEYS as f64
            );
        }
    }
}
