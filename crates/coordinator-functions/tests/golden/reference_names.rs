/*! Project function names for recorded reference cases and shared benchmarks. */

use std::collections::HashMap;
use std::sync::LazyLock;

struct ReferenceNames {
    exact: HashMap<&'static str, &'static str>,
    folded: HashMap<String, &'static str>,
}

static SCALAR_NAMES: LazyLock<ReferenceNames> = LazyLock::new(|| {
    let mut exact = HashMap::new();
    let mut folded = HashMap::new();
    for row in include_str!("scalar-function-names.tsv").lines().skip(1) {
        let mut columns = row.split('\t');
        let old = columns.next().expect("previous name");
        let new = columns.next().expect("new name");
        exact.insert(old, new);
        if columns.next() == Some("true") && !old.eq_ignore_ascii_case(new) {
            folded.insert(old.to_ascii_lowercase(), new);
        }
    }
    ReferenceNames { exact, folded }
});

/** Map a reference identifier to its project name using its original case rule. */
pub fn scalar_name(name: &str) -> &str {
    if name == "modulo" {
        return "mod";
    }
    SCALAR_NAMES
        .exact
        .get(name)
        .copied()
        .or_else(|| SCALAR_NAMES.folded.get(&name.to_ascii_lowercase()).copied())
        .unwrap_or(name)
}
