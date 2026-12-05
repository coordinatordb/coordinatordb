/*!
 * Build script: compiles the console manual from `help/` into
 * `$OUT_DIR/help_pages.rs`, which `src/help/mod.rs` includes.
 *
 * The pages are text files, `help/<section directory>/<slug>.txt`, one directory
 * per [`Section`]. The script validates every page and fails the build with a
 * `file:line: message` list, so a broken page never reaches the executable.
 *
 * # Page format
 *
 * A header of `key: value` lines, one blank line, then the body:
 *
 * ```text
 * name: INSERT
 * summary: add rows to a table
 * aliases: REPLACE
 * see-also: UPDATE, DELETE
 *
 * SYNOPSIS
 *        INSERT INTO table-name [(column [, ...])] VALUES (expr [, ...]) [, ...]
 *
 * DESCRIPTION
 *        Adds rows ...
 * ```
 *
 * * `name` (required) - the page name. The file name is its slug: lower case,
 *   spaces as `-`, a leading `.` dropped (`CREATE TABLE` -> `create-table.txt`).
 * * `summary` (required) - at most [`MAX_SUMMARY`] characters without a final
 *   period; rendered as `NAME - summary` and in the index.
 * * `aliases` - comma-separated topics that also open the page.
 * * `see-also` - comma-separated names of other pages, rendered under SEE ALSO.
 *
 * Page names and aliases are topics: each must be unique ignoring ASCII case and
 * repeated spaces. In the body a line at column 0 is a heading (upper-case letters
 * and spaces, preceded by a blank line); every other non-empty line is indented
 * [`INDENT`] spaces. `NAME` and `SEE ALSO` are generated from the header, and each
 * page has its section's [`Section::required_headings`] in order. No line is wider
 * than [`MAX_WIDTH`] characters or holds a tab, a carriage return, or trailing
 * spaces.
 *
 * # Output
 *
 * * `PAGES: [Page; N]` - sorted by section, then by name, so the index is printed
 *   in order without sorting at run time; `see_also` holds indexes into `PAGES`.
 * * `TOPICS: [(&str, u16); M]` - every name and alias normalized (ASCII upper
 *   case, single spaces) with the index of its page, sorted for binary search.
 *   Aliases live only here: a page does not print them.
 */

#[allow(dead_code)]
#[path = "src/help/section.rs"]
mod section;

use section::Section;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{env, fs};

/** The widest line a page source may have, in characters: the `man` default. */
const MAX_WIDTH: usize = 80;

/** The indentation of body text, as in `man`. */
const INDENT: usize = 7;

/**
 * The longest summary. It keeps `NAME - summary` within [`MAX_WIDTH`] for names up
 * to 15 characters; the unit tests check the rendered width of every page and of
 * the index.
 */
const MAX_SUMMARY: usize = 55;

/** A validated page source. */
struct Source {
    /** The path shown in error messages, relative to the crate (`help/sql/select.txt`). */
    label: String,
    section: Section,
    name: String,
    summary: String,
    aliases: Vec<String>,
    /** The `see-also` names with the header line they came from. */
    see_also: Vec<(String, usize)>,
    /** The body, ending with exactly one newline. */
    body: String,
}

/**
 * Read, validate, and compile the pages.
 *
 * # Panics
 *
 * On an invalid page (with every error found), an unreadable `help/` tree, or an
 * output file that cannot be written: a build script reports failure by panicking.
 */
fn main() {
    let manifest =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"));
    // A directory makes cargo rerun the script when anything under it changes. The
    // section table is part of the script too.
    println!("cargo::rerun-if-changed=help");
    println!("cargo::rerun-if-changed=src/help/section.rs");
    let mut errors = Vec::new();
    let pages = read_pages(&manifest.join("help"), &mut errors);
    let generated = generate(&pages, &mut errors);
    if !errors.is_empty() {
        panic!("invalid manual pages:\n{}", errors.join("\n"));
    }
    let output =
        PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR")).join("help_pages.rs");
    fs::write(&output, generated)
        .unwrap_or_else(|error| panic!("cannot write {}: {error}", output.display()));
}

/**
 * Read every page under `root`, section by section in [`Section::ALL`] order and by
 * file name within a section.
 *
 * Unknown directories and stray files are errors, so a page cannot silently go
 * missing from the manual.
 */
fn read_pages(root: &Path, errors: &mut Vec<String>) -> Vec<Source> {
    for entry in sorted_entries(root) {
        let name = entry
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        if !entry.is_dir()
            || !Section::ALL
                .iter()
                .any(|section| section.directory() == name)
        {
            errors.push(format!(
                "help/{name}: not a section directory (see src/help/section.rs)"
            ));
        }
    }
    let mut pages = Vec::new();
    for section in Section::ALL {
        let directory = root.join(section.directory());
        if !directory.is_dir() {
            continue;
        }
        for file in sorted_entries(&directory) {
            let file_name = file
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned();
            let label = format!("help/{}/{file_name}", section.directory());
            if file.extension().is_none_or(|extension| extension != "txt") || !file.is_file() {
                errors.push(format!("{label}: a page source is a .txt file"));
                continue;
            }
            match fs::read_to_string(&file) {
                Ok(text) => pages.extend(parse_page(label, section, &file, &text, errors)),
                Err(error) => errors.push(format!("{label}: {error}")),
            }
        }
    }
    pages
}

/**
 * The entries of `directory`, sorted by path.
 *
 * # Panics
 *
 * When the directory cannot be read.
 */
fn sorted_entries(directory: &Path) -> Vec<PathBuf> {
    let unreadable =
        |error: std::io::Error| -> ! { panic!("cannot read {}: {error}", directory.display()) };
    let entries = fs::read_dir(directory).unwrap_or_else(|error| unreadable(error));
    let mut paths: Vec<PathBuf> = entries
        .map(|entry| entry.unwrap_or_else(|error| unreadable(error)).path())
        .collect();
    paths.sort();
    paths
}

/**
 * Validate one page source.
 *
 * # Returns
 *
 * The page, or `None` when its header is unusable. Every problem found is pushed
 * to `errors` as `label:line: message`.
 */
fn parse_page(
    label: String,
    section: Section,
    file: &Path,
    text: &str,
    errors: &mut Vec<String>,
) -> Option<Source> {
    let mut fail = |line: usize, message: &str| errors.push(format!("{label}:{line}: {message}"));
    let lines: Vec<&str> = text
        .strip_suffix('\n')
        .unwrap_or(text)
        .split('\n')
        .collect();
    for (index, line) in lines.iter().enumerate() {
        if line.contains(['\t', '\r']) {
            fail(index + 1, "tabs and carriage returns are not allowed");
        }
        if line.ends_with(' ') {
            fail(index + 1, "trailing spaces");
        }
        if line.chars().count() > MAX_WIDTH {
            fail(index + 1, &format!("wider than {MAX_WIDTH} characters"));
        }
    }

    let Some(blank) = lines.iter().position(|line| line.is_empty()) else {
        fail(
            1,
            "the header must be followed by a blank line and the body",
        );
        return None;
    };
    let mut fields: BTreeMap<&str, (&str, usize)> = BTreeMap::new();
    for (index, line) in lines[..blank].iter().enumerate() {
        let Some((key, value)) = line.split_once(':') else {
            fail(index + 1, "a header line is `key: value`");
            continue;
        };
        if !matches!(key, "name" | "summary" | "aliases" | "see-also") {
            fail(index + 1, &format!("unknown header key `{key}`"));
        } else if fields.insert(key, (value.trim(), index + 1)).is_some() {
            fail(index + 1, &format!("`{key}` is given twice"));
        }
    }
    let list = |key: &str| -> Vec<(String, usize)> {
        fields.get(key).map_or_else(Vec::new, |&(value, line)| {
            value
                .split(',')
                .map(|item| (item.split_whitespace().collect::<Vec<_>>().join(" "), line))
                .collect()
        })
    };
    let aliases = list("aliases");
    let see_also = list("see-also");
    for (item, line) in aliases.iter().chain(&see_also) {
        if item.is_empty() {
            fail(*line, "an empty list item");
        }
    }
    let (Some(&(name, name_line)), Some(&(summary, summary_line))) =
        (fields.get("name"), fields.get("summary"))
    else {
        fail(1, "`name` and `summary` are required");
        return None;
    };
    if name.is_empty() || name.split_whitespace().collect::<Vec<_>>().join(" ") != name {
        fail(name_line, "a name is words separated by single spaces");
    }
    let slug = name
        .trim_start_matches('.')
        .to_ascii_lowercase()
        .replace(' ', "-");
    if file.file_stem().is_none_or(|stem| stem != slug.as_str()) {
        fail(
            name_line,
            &format!("the file of page `{name}` must be named {slug}.txt"),
        );
    }
    if summary.is_empty() || summary.ends_with('.') || summary.chars().count() > MAX_SUMMARY {
        fail(
            summary_line,
            &format!("a summary has 1 to {MAX_SUMMARY} characters and no final period"),
        );
    }

    let body_start = blank + 1;
    check_body(section, &lines[body_start..], body_start, &mut fail);
    let mut body = lines[body_start..].join("\n");
    body.push('\n');
    Some(Source {
        label,
        section,
        name: name.to_owned(),
        summary: summary.to_owned(),
        aliases: aliases.into_iter().map(|(alias, _)| alias).collect(),
        see_also,
        body,
    })
}

/**
 * Check the layout of a page body that starts after line `offset` of its file:
 * headings, indentation, blank lines, and the section's required headings.
 */
fn check_body(section: Section, body: &[&str], offset: usize, fail: &mut impl FnMut(usize, &str)) {
    let mut headings = Vec::new();
    for (index, line) in body.iter().enumerate() {
        let number = offset + index + 1;
        let previous = index.checked_sub(1).map(|previous| body[previous]);
        if line.is_empty() {
            if previous.is_none_or(str::is_empty) {
                fail(
                    number,
                    "the body starts with a heading and has no runs of blank lines",
                );
            }
        } else if line.starts_with(' ') {
            if index == 0 {
                fail(number, "the body starts with a heading");
            } else if line.len() - line.trim_start().len() < INDENT {
                fail(
                    number,
                    &format!("body text is indented at least {INDENT} spaces"),
                );
            }
        } else if !line
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte == b' ')
        {
            fail(
                number,
                &format!("a line at column 0 is a heading; other text is indented {INDENT} spaces"),
            );
        } else if previous.is_some_and(|previous| !previous.is_empty()) {
            fail(number, "a heading follows a blank line");
        } else if matches!(*line, "NAME" | "SEE ALSO") {
            fail(number, &format!("{line} is generated from the header"));
        } else if headings.contains(line) {
            fail(number, &format!("the heading {line} is repeated"));
        } else {
            headings.push(*line);
        }
    }
    if body.last().is_some_and(|line| line.is_empty()) {
        fail(offset + body.len(), "the page ends with a blank line");
    }
    // Each required heading is searched after the previous one found, so one
    // missing heading does not hide the others.
    let mut from = 0;
    for required in section.required_headings() {
        match headings[from..]
            .iter()
            .position(|heading| heading == required)
        {
            Some(found) => from += found + 1,
            None => {
                let order = section.required_headings().join(", ");
                fail(
                    offset + 1,
                    &format!(
                        "missing or misplaced heading {required} (required, in this order: {order})"
                    ),
                );
            }
        }
    }
}

/** The lookup key of a topic: ASCII upper case, words separated by single spaces. */
fn normalize(topic: &str) -> String {
    topic
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase()
}

/**
 * Generate the Rust source of `PAGES` and `TOPICS`. Duplicate topics and unknown
 * `see-also` names are pushed to `errors`.
 */
fn generate(pages: &[Source], errors: &mut Vec<String>) -> String {
    // `TOPICS` and `see_also` store page indexes as u16.
    if pages.len() > usize::from(u16::MAX) {
        errors.push(format!(
            "{} pages; the manual holds at most {}",
            pages.len(),
            u16::MAX
        ));
    }
    let mut order: Vec<usize> = (0..pages.len()).collect();
    order.sort_by(|&a, &b| {
        (pages[a].section, &pages[a].name).cmp(&(pages[b].section, &pages[b].name))
    });
    let position: Vec<usize> = {
        let mut position = vec![0; pages.len()];
        for (rank, &index) in order.iter().enumerate() {
            position[index] = rank;
        }
        position
    };

    let mut topics: BTreeMap<String, usize> = BTreeMap::new();
    for (index, page) in pages.iter().enumerate() {
        for topic in std::iter::once(&page.name).chain(&page.aliases) {
            if let Some(&other) = topics.get(&normalize(topic)) {
                errors.push(format!(
                    "{}: topic `{topic}` already opens page `{}`",
                    page.label, pages[other].name
                ));
            } else {
                topics.insert(normalize(topic), index);
            }
        }
    }

    let mut out = String::from("// @generated by build.rs from help/**/*.txt. Do not edit.\n\n");
    let _ = writeln!(out, "static PAGES: [Page; {}] = [", pages.len());
    for &index in &order {
        let page = &pages[index];
        let mut see_also = Vec::new();
        for (name, line) in &page.see_also {
            match pages.iter().position(|other| other.name == *name) {
                Some(other) if other == index => {
                    errors.push(format!(
                        "{}:{line}: a page does not refer to itself",
                        page.label
                    ));
                }
                Some(other) if see_also.contains(&position[other]) => {
                    errors.push(format!("{}:{line}: `{name}` is listed twice", page.label));
                }
                Some(other) => see_also.push(position[other]),
                None => errors.push(format!(
                    "{}:{line}: see-also names no page `{name}`",
                    page.label
                )),
            }
        }
        let see_also: Vec<String> = see_also.iter().map(usize::to_string).collect();
        let _ = writeln!(
            out,
            "    Page {{ name: {:?}, section: Section::{:?}, summary: {:?}, see_also: &[{}], body: {:?} }},",
            page.name,
            page.section,
            page.summary,
            see_also.join(", "),
            page.body,
        );
    }
    out.push_str("];\n\n");
    let _ = writeln!(out, "static TOPICS: [(&str, u16); {}] = [", topics.len());
    for (topic, index) in &topics {
        let _ = writeln!(out, "    ({topic:?}, {}),", position[*index]);
    }
    out.push_str("];\n");
    out
}
