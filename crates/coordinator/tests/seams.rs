/*!
 * Seam guard — the engine route is a fixed set of one-per-crate traits and named
 * entrypoints, and the workspace stays a single live path. This is an
 * architectural invariant, not a correctness check: correctness is checked
 * elsewhere; this keeps the route singular and the tree clean so the pinned facade
 * can be expand-then-contract behind the seams and drift is a build failure rather
 * than a hand-maintained "which path is active" contract.
 */

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/** The owned seam traits: each must be declared exactly once, in its named crate. */
const SEAM_TRAITS: &[(&str, &str)] = &[
    ("Engine", "coordinator-engine"),
    ("Catalog", "coordinator-catalog"),
    ("Planner", "coordinator-plan"),
    ("Executor", "coordinator-exec"),
    ("StorageEngine", "coordinator-storage"),
    ("StorageTable", "coordinator-storage"),
];

/**
 * The entrypoint crates, exempt from the no-orphan-crate rule: they are used from
 * outside the workspace, so they need no reverse dependency inside it.
 *
 * * `coordinator` - the facade library an external caller links.
 * * `coordinator-cli` - the `coordinator-db` executable; a binary is run, not linked.
 * * `coordinator-collation-gen` - the executable `coordinator-collation/data/generate.sh`
 *   runs to write the collation data the collation crate embeds; it is run, not linked.
 */
const ENTRYPOINT_CRATES: &[&str] = &[
    "coordinator",
    "coordinator-cli",
    "coordinator-collation-gen",
];

/**
 * Backup / scratch file suffixes that must never appear in the tree; the workspace
 * holds source only, with no parked copies.
 */
const FORBIDDEN_SUFFIXES: &[&str] = &[
    ".bak",
    ".orig",
    ".tmp",
    ".rej",
    ".swp",
    ".DELETE",
    ".canonical",
    ".flat_survivor",
];

/**
 * Walk up from this crate's manifest dir to the workspace root (the Cargo.toml
 * that declares `[workspace]`).
 */
fn workspace_root() -> PathBuf {
    let mut dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    loop {
        let manifest = dir.join("Cargo.toml");
        if manifest.exists()
            && fs::read_to_string(&manifest)
                .map(|s| s.contains("[workspace]"))
                .unwrap_or(false)
        {
            return dir;
        }
        if !dir.pop() {
            panic!(
                "workspace root (a Cargo.toml with [workspace]) not found above CARGO_MANIFEST_DIR"
            );
        }
    }
}

/**
 * Push every file under `dir` into `out`, recursively; skips `target`, hidden, and unreadable
 * directories.
 */
fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            // Skip build output and hidden dirs (e.g. target/, .git/).
            if name == "target" || name.starts_with('.') {
                continue;
            }
            collect_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

/** Every `.rs` file under `crates_dir`. */
fn rust_files(crates_dir: &Path) -> Vec<PathBuf> {
    let mut all = Vec::new();
    collect_files(crates_dir, &mut all);
    all.into_iter()
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("rs"))
        .collect()
}

/** The crate directory of `file` (first component below `crates_dir`), or `None` outside it. */
fn crate_name_of(file: &Path, crates_dir: &Path) -> Option<String> {
    file.strip_prefix(crates_dir)
        .ok()?
        .components()
        .next()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
}

/** The names of the directories directly under `crates_dir`. */
fn crate_dirs(crates_dir: &Path) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    if let Ok(entries) = fs::read_dir(crates_dir) {
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                if let Some(n) = entry.file_name().to_str() {
                    set.insert(n.to_string());
                }
            }
        }
    }
    set
}

/**
 * True if `line` declares `pub trait <name>` and the next char ends the
 * identifier, so `Engine` does not match `EngineExt`.
 */
fn declares_pub_trait(line: &str, name: &str) -> bool {
    let Some(rest) = line.trim_start().strip_prefix(&format!("pub trait {name}")) else {
        return false;
    };
    matches!(
        rest.chars().next(),
        None | Some(' ') | Some('<') | Some('{') | Some(':')
    )
}

/** True if `line` declares `pub fn <name>` (function, not a `pub use` re-export). */
fn declares_pub_fn(line: &str, name: &str) -> bool {
    let Some(rest) = line.trim_start().strip_prefix(&format!("pub fn {name}")) else {
        return false;
    };
    matches!(rest.chars().next(), Some('(') | Some('<') | Some(' '))
}

/**
 * Each owned seam trait is declared exactly once, in its named crate. A second
 * declaration (anywhere) or a declaration in the wrong crate is a forked route.
 */
#[test]
fn one_trait_per_named_seam_in_its_crate() {
    let crates_dir = workspace_root().join("crates");
    let files = rust_files(&crates_dir);

    for (trait_name, owner) in SEAM_TRAITS {
        let mut decl_crates: Vec<String> = Vec::new();
        for file in &files {
            let Ok(text) = fs::read_to_string(file) else {
                continue;
            };
            let count = text
                .lines()
                .filter(|l| declares_pub_trait(l, trait_name))
                .count();
            for _ in 0..count {
                if let Some(name) = crate_name_of(file, &crates_dir) {
                    decl_crates.push(name);
                }
            }
        }
        assert_eq!(
            decl_crates.len(),
            1,
            "SEAM INVARIANT: `pub trait {trait_name}` must be declared exactly once; \
             found {} declaration(s) in {decl_crates:?}. The seam stays a single trait so the route cannot fork.",
            decl_crates.len()
        );
        assert_eq!(
            &decl_crates[0], owner,
            "SEAM INVARIANT: `pub trait {trait_name}` must live in `{owner}`; found in `{}`.",
            decl_crates[0]
        );
    }
}

/** The SQL front end has exactly one `pub fn parse` entrypoint, in `coordinator-sql`. */
#[test]
fn one_parse_entrypoint_in_coordinator_sql() {
    let crates_dir = workspace_root().join("crates");
    let files = rust_files(&crates_dir);
    let mut decl_crates: Vec<String> = Vec::new();
    for file in &files {
        let Ok(text) = fs::read_to_string(file) else {
            continue;
        };
        let count = text.lines().filter(|l| declares_pub_fn(l, "parse")).count();
        for _ in 0..count {
            if let Some(name) = crate_name_of(file, &crates_dir) {
                decl_crates.push(name);
            }
        }
    }
    assert_eq!(
        decl_crates.len(),
        1,
        "SEAM INVARIANT: the SQL front end must have exactly one `pub fn parse` entrypoint; \
         found {} in {decl_crates:?}.",
        decl_crates.len()
    );
    assert_eq!(
        decl_crates[0], "coordinator-sql",
        "SEAM INVARIANT: `pub fn parse` must live in `coordinator-sql`; found in `{}`.",
        decl_crates[0]
    );
}

/**
 * Every component crate is depended on by at least one other crate. An orphan
 * (zero reverse dependencies) is a crate the route no longer uses — an
 * abandonment/fork signal. The [`ENTRYPOINT_CRATES`] (the facade and the executables)
 * are exempt.
 */
#[test]
fn no_orphan_crate() {
    let crates_dir = workspace_root().join("crates");
    let dirs = crate_dirs(&crates_dir);

    let mut referenced: BTreeSet<String> = BTreeSet::new();
    for owner in &dirs {
        let manifest = crates_dir.join(owner).join("Cargo.toml");
        let text = fs::read_to_string(&manifest).unwrap_or_default();
        for other in &dirs {
            if other == owner {
                continue;
            }
            if text.contains(&format!("\"../{other}\"")) {
                referenced.insert(other.clone());
            }
        }
    }

    let orphans: Vec<&String> = dirs
        .iter()
        .filter(|c| !ENTRYPOINT_CRATES.contains(&c.as_str()) && !referenced.contains(*c))
        .collect();
    assert!(
        orphans.is_empty(),
        "SEAM INVARIANT: orphan crate(s) with no reverse dependency: {orphans:?}. \
         Every component crate must be depended on by another; only the entrypoints {ENTRYPOINT_CRATES:?} are exempt. \
         Wire it into the route or remove it — do not park a competing implementation."
    );
}

/**
 * No crate selects behavior with cargo features. There is one build and one live
 * path; variants are split into crates and chosen by code, never feature-gated.
 */
#[test]
fn no_behavior_selecting_cargo_features() {
    let crates_dir = workspace_root().join("crates");
    let mut offenders: Vec<String> = Vec::new();
    for c in crate_dirs(&crates_dir) {
        let text = fs::read_to_string(crates_dir.join(&c).join("Cargo.toml")).unwrap_or_default();
        let mut in_features = false;
        for line in text.lines() {
            let t = line.trim();
            if t.starts_with('[') {
                in_features = t == "[features]";
                continue;
            }
            if in_features {
                let code = t.split('#').next().unwrap_or("").trim();
                if !code.is_empty() && code.contains('=') {
                    offenders.push(c.clone());
                    break;
                }
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "SEAM INVARIANT: crate(s) declare a non-empty [features] table: {offenders:?}. \
         Behavior must not be selected by cargo features — there is one build and one live path."
    );
}

/**
 * Source files are valid Rust only (no injected non-code markers), and the tree
 * carries no backup/scratch files.
 */
#[test]
fn no_injected_markers_or_backup_files() {
    let crates_dir = workspace_root().join("crates");
    let mut all = Vec::new();
    collect_files(&crates_dir, &mut all);

    let mut backups: Vec<String> = Vec::new();
    for file in &all {
        let name = file.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let is_backup = name.ends_with('~')
            || FORBIDDEN_SUFFIXES
                .iter()
                .any(|suffix| name.ends_with(suffix));
        if is_backup {
            backups.push(
                file.strip_prefix(&crates_dir)
                    .unwrap_or(file)
                    .display()
                    .to_string(),
            );
        }
    }
    assert!(
        backups.is_empty(),
        "SEAM INVARIANT: backup/scratch file(s) in the tree: {backups:?}. The workspace holds source only."
    );

    // The HTML comment opener is never valid Rust, so an injected HTML comment in a
    // `.rs` file is corruption, not code. Only the opener is flagged (the closer is
    // an ordinary prose arrow in comments). Built via concat! so this guard never
    // contains -- and therefore never flags -- the marker itself.
    let html_open = concat!("<!", "--");
    let mut marked: Vec<String> = Vec::new();
    for file in all
        .iter()
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("rs"))
    {
        let text = fs::read_to_string(file).unwrap_or_default();
        if text.contains(html_open) {
            marked.push(
                file.strip_prefix(&crates_dir)
                    .unwrap_or(file)
                    .display()
                    .to_string(),
            );
        }
    }
    assert!(
        marked.is_empty(),
        "SEAM INVARIANT: Rust source with injected non-code markers (HTML comments): {marked:?}. \
         Source files are valid Rust only."
    );
}

/**
 * The fallback error codes, as they appear when raised. Each exists only for an error
 * whose cause is unknown: `SQL_ERROR` (via `Error::sql`) and `CONSTRAINT_VIOLATION`.
 * Engine code always knows the cause of the errors it detects, so it names the
 * specific code instead.
 */
const FALLBACK_RAISES: &[&str] = &[
    "Error::sql(",
    "ErrorCode::SqlError",
    "ErrorCode::ConstraintViolation",
];

/**
 * The places allowed to name a fallback code outside tests, as `(file, needle)` with
 * the file relative to `crates/`. Only the definition of the fallback constructor.
 */
const FALLBACK_ALLOWED: &[(&str, &str)] =
    &[("coordinator-types/src/error.rs", "ErrorCode::SqlError")];

/**
 * End of the item that starts at `bytes[start..]`: the index just past its closing
 * `}`, or past the `;` of a body-less item such as `mod tests;`, or past the `,` of a
 * struct field or match arm. Skips string, char, and comment contents, so a brace
 * inside them does not count.
 */
fn item_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 0usize;
    let mut i = start;
    while i < bytes.len() {
        match bytes[i] {
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i += 2;
                continue;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
            }
            // A char literal ('{', '\n'), not a lifetime ('a): skip to its closing quote.
            b'\'' if bytes.get(i + 2) == Some(&b'\'') || bytes.get(i + 1) == Some(&b'\\') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
            }
            b'{' => depth += 1,
            // The enclosing block closes first: the item was its last member.
            b'}' if depth == 0 => return i,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return i + 1;
                }
            }
            b';' | b',' if depth == 0 => return i + 1,
            _ => {}
        }
        i += 1;
    }
    bytes.len()
}

/**
 * Split one source file into its non-test text and the files of its test-only
 * modules: every `#[cfg(test)]` item is removed, and a `#[cfg(test)] mod name;`
 * declaration names a file (`name.rs` or `name/mod.rs`) that is test code as a whole.
 *
 * # Returns
 *
 * The file's text with test items replaced by blank lines (so line numbers stay), and
 * the paths of the test-only module files it declares.
 */
fn without_test_items(file: &Path, text: &str) -> (String, Vec<PathBuf>) {
    const MARKER: &str = "#[cfg(test)]";
    let stem = file.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let parent = file.parent().unwrap_or(Path::new(""));
    // `lib.rs`, `main.rs`, and `mod.rs` declare submodules next to themselves; any
    // other file declares them in the directory named after it.
    let module_dir = match stem {
        "lib" | "main" | "mod" => parent.to_path_buf(),
        _ => parent.join(stem),
    };

    let mut out = String::with_capacity(text.len());
    let mut test_files = Vec::new();
    let mut rest = 0;
    while let Some(found) = text[rest..].find(MARKER) {
        let start = rest + found;
        // Only an attribute at the start of a line: a mention in a comment or a string
        // is not one.
        let line_start = text[..start].rfind('\n').map_or(0, |i| i + 1);
        if !text[line_start..start].trim().is_empty() {
            out.push_str(&text[rest..start + MARKER.len()]);
            rest = start + MARKER.len();
            continue;
        }
        let end = item_end(text.as_bytes(), start + MARKER.len());
        let item = &text[start..end];
        let is_ident = |name: &&str| name.chars().all(|c| c.is_alphanumeric() || c == '_');
        let declared = item
            .trim_end_matches(';')
            .rsplit("mod ")
            .next()
            .filter(is_ident);
        if let Some(name) = declared.filter(|_| !item.contains('{')) {
            test_files.push(module_dir.join(format!("{name}.rs")));
            test_files.push(module_dir.join(name).join("mod.rs"));
        }
        out.push_str(&text[rest..start]);
        out.extend(std::iter::repeat_n('\n', item.matches('\n').count()));
        rest = end;
    }
    out.push_str(&text[rest..]);
    (out, test_files)
}

/**
 * The non-test code of every crate's `src/`, as `(path relative to crates/, text)`: each
 * file with its test items blanked (see [`without_test_items`]), and the files of
 * test-only modules left out.
 */
fn non_test_sources(crates_dir: &Path) -> Vec<(String, String)> {
    let sources: Vec<PathBuf> = rust_files(crates_dir)
        .into_iter()
        .filter(|p| {
            let rel = p.strip_prefix(crates_dir).unwrap_or(p);
            rel.components()
                .nth(1)
                .is_some_and(|c| c.as_os_str() == "src")
        })
        .collect();

    let mut test_only = BTreeSet::new();
    let mut code = Vec::new();
    for file in &sources {
        let text = fs::read_to_string(file).unwrap_or_default();
        let (non_test, test_files) = without_test_items(file, &text);
        test_only.extend(test_files);
        code.push((file, non_test));
    }
    code.into_iter()
        .filter(|(file, _)| !test_only.contains(*file))
        .map(|(file, text)| {
            (
                file.strip_prefix(crates_dir)
                    .unwrap_or(file)
                    .to_string_lossy()
                    .into_owned(),
                text,
            )
        })
        .collect()
}

/**
 * The code lines of `text`, numbered from 1: lines that start a line comment, open a
 * block comment, or continue one with `*` are skipped, and with them the doctests,
 * which are test code.
 */
fn code_lines(text: &str) -> impl Iterator<Item = (usize, &str)> {
    text.lines()
        .enumerate()
        .map(|(i, line)| (i + 1, line))
        .filter(|(_, line)| {
            let trimmed = line.trim_start();
            !(trimmed.starts_with("//") || trimmed.starts_with('*') || trimmed.starts_with("/*"))
        })
}

/** The crate directory a path relative to `crates/` is in. */
fn crate_of(rel: &str) -> &str {
    rel.split('/').next().unwrap_or(rel)
}

/**
 * No engine source raises a fallback code. A fallback in engine code means a detected
 * error lost its cause: clients would see `SQL_ERROR` where a specific code belongs.
 * Tests may use them freely; so may comments.
 */
#[test]
fn no_fallback_error_codes_outside_tests() {
    let crates_dir = workspace_root().join("crates");
    let mut offenders = Vec::new();
    for (rel, text) in &non_test_sources(&crates_dir) {
        for (number, line) in code_lines(text) {
            for needle in FALLBACK_RAISES {
                if line.contains(needle) && !FALLBACK_ALLOWED.contains(&(rel.as_str(), needle)) {
                    offenders.push(format!("{rel}:{number}: {}", line.trim_start()));
                }
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "SEAM INVARIANT: engine code raises a fallback error code:\n  {}\n\
         Name the specific ErrorCode where the error is detected (see docs/operations/error-codes.mdx).",
        offenders.join("\n  ")
    );
}

/** The one file outside the engine crates that names them: the list of built-in engines. */
const ENGINE_LIST: &str = "coordinator-engine/src/registry.rs";

/**
 * The table engine crates, as `(crate directory, engine name)`: each crate whose code
 * implements `StorageEngine`, with the name its `pub const ENGINE_NAME` gives the engine.
 *
 * # Panics
 *
 * When an engine crate declares no `ENGINE_NAME`, or no crate implements an engine.
 */
fn engine_crates(sources: &[(String, String)]) -> Vec<(String, String)> {
    let crates: BTreeSet<&str> = sources
        .iter()
        .filter(|(_, text)| {
            code_lines(text).any(|(_, line)| line.contains("impl StorageEngine for"))
        })
        .map(|(rel, _)| crate_of(rel))
        .collect();
    assert!(
        !crates.is_empty(),
        "SEAM INVARIANT: no crate implements `StorageEngine`"
    );
    crates
        .into_iter()
        .map(|krate| {
            let name = sources
                .iter()
                .filter(|(rel, _)| crate_of(rel) == krate)
                .flat_map(|(_, text)| {
                    code_lines(text)
                        .map(|(_, line)| line.trim())
                        .collect::<Vec<_>>()
                })
                .find_map(|line| {
                    line.strip_prefix("pub const ENGINE_NAME: &str = \"")?
                        .strip_suffix("\";")
                })
                .unwrap_or_else(|| {
                    panic!(
                        "SEAM INVARIANT: engine crate {krate} declares no `pub const ENGINE_NAME`"
                    )
                });
            (krate.to_string(), name.to_string())
        })
        .collect()
}

/** True if `line` holds `word` with no identifier character on either side. */
fn contains_word(line: &str, word: &str) -> bool {
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    line.match_indices(word).any(|(at, _)| {
        !line[..at].chars().next_back().is_some_and(is_ident)
            && !line[at + word.len()..].chars().next().is_some_and(is_ident)
    })
}

/**
 * Exactly one file outside the engine crates names them: the list of built-in engines
 * (`coordinator-engine/src/registry.rs`). Every other crate finds an engine through the
 * registry, so a new engine is one line in that list.
 */
#[test]
fn one_file_names_the_engine_crates() {
    let crates_dir = workspace_root().join("crates");
    let sources = non_test_sources(&crates_dir);
    let engines = engine_crates(&sources);
    let idents: Vec<String> = engines
        .iter()
        .map(|(krate, _)| krate.replace('-', "_"))
        .collect();
    let naming: BTreeSet<&str> = sources
        .iter()
        .filter(|(rel, _)| !engines.iter().any(|(krate, _)| krate == crate_of(rel)))
        .filter(|(_, text)| {
            code_lines(text)
                .any(|(_, line)| idents.iter().any(|ident| line.contains(ident.as_str())))
        })
        .map(|(rel, _)| rel.as_str())
        .collect();
    assert_eq!(
        naming,
        BTreeSet::from([ENGINE_LIST]),
        "SEAM INVARIANT: the engine crates {idents:?} must be named by {ENGINE_LIST} alone"
    );
}

/**
 * An engine's name is spelled only in its own crate and the built-in registry.
 * Other layers check capabilities and ask the registry for their default engine. The parser takes any engine name, so its code holds none, not even as an
 * identifier. Tests may spell names.
 */
#[test]
fn engine_names_stay_in_their_crates() {
    let crates_dir = workspace_root().join("crates");
    let sources = non_test_sources(&crates_dir);
    let mut offenders = Vec::new();
    for (krate, name) in engine_crates(&sources) {
        let literal = format!("\"{name}\"");
        for (rel, text) in sources
            .iter()
            .filter(|(rel, _)| crate_of(rel) != krate && rel != ENGINE_LIST)
        {
            let parser = crate_of(rel) == "coordinator-sql";
            for (number, line) in code_lines(text) {
                if line.contains(&literal) || (parser && contains_word(line, &name)) {
                    offenders.push(format!("{rel}:{number}: {}", line.trim_start()));
                }
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "SEAM INVARIANT: an engine name is spelled outside its crate:\n  {}\n\
         Check a capability, or ask the registry for the default engine.",
        offenders.join("\n  ")
    );
}
