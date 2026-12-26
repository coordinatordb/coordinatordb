/*!
 * The console manual: man-style pages for the console commands and the SQL
 * statements, shown by the `help` command (see `console`).
 *
 * The page sources are text files under `crates/coordinator-cli/help/`, one
 * directory per [`Section`]. `build.rs` validates them and compiles them into
 * [`PAGES`] and [`TOPICS`], so the manual ships inside the executable and `help`
 * works without a server round trip. `psql` builds its `\h` help the same way,
 * from documentation sources at build time. A new page is a new file; a new section
 * is a [`Section`] variant plus its directory. The source format is described in
 * `build.rs`.
 *
 * [`lookup`] resolves a topic to a page; [`man`] renders pages and the index.
 */

pub mod man;
// `Section::ALL`, `directory`, and `required_headings` serve `build.rs`, which
// compiles the same file; the executable itself does not call them.
#[allow(dead_code)]
mod section;

pub use section::Section;

/** One manual page, as compiled from its source file by `build.rs`. */
#[derive(Debug)]
pub struct Page {
    /** The page name: `SELECT`, `CREATE TABLE`, `help`. */
    pub name: &'static str,
    /** The section the page belongs to. */
    pub section: Section,
    /** A one-line description, shown as `NAME - summary` and in the index. */
    pub summary: &'static str,
    /** The pages listed under SEE ALSO, as indexes into [`PAGES`]. */
    pub see_also: &'static [u16],
    /**
     * The body: headings at column 0, text indented 7 spaces, one newline at the
     * end. `NAME` and `SEE ALSO` are not part of it.
     */
    pub body: &'static str,
}

// `PAGES: [Page; N]`, sorted by section, then by name; and
// `TOPICS: [(&str, u16); M]`, every page name and alias as a lookup key (see
// `normalize`) with the index of its page in `PAGES`, sorted by key.
include!(concat!(env!("OUT_DIR"), "/help_pages.rs"));

/** What a `help` topic resolves to. */
#[derive(Debug)]
pub enum Lookup {
    /** No topic: the list of all pages. */
    Index,
    /** The page the topic names. */
    Page(&'static Page),
    /**
     * The topic is the first words of several pages (`create` for `CREATE INDEX`,
     * `CREATE TABLE`, ...), in [`PAGES`] order.
     */
    Several(Vec<&'static Page>),
    /** Nothing matches. */
    Missing,
}

/** Every page, sorted by section, then by name. */
pub fn pages() -> &'static [Page] {
    &PAGES
}

/**
 * Resolve the topic of `help TOPIC`.
 *
 * Matching ignores ASCII case and repeated spaces. A topic that names a page or an
 * alias opens that page. Otherwise the topic may be the first words of page names
 * or aliases: one matching page opens directly (`alter` -> `ALTER TABLE`), several
 * are listed (`create`). Partial words do not match.
 *
 * # Examples
 *
 * ```text
 * lookup("")             -> Index
 * lookup("select")       -> Page(SELECT)
 * lookup("Create  Table") -> Page(CREATE TABLE)
 * lookup("replace")      -> Page(INSERT)
 * lookup("create")       -> Several([CREATE INDEX, CREATE TABLE, CREATE TRIGGER, CREATE VIEW])
 * lookup("sel")          -> Missing
 * ```
 */
pub fn lookup(topic: &str) -> Lookup {
    let key = normalize(topic);
    if key.is_empty() {
        return Lookup::Index;
    }
    if let Ok(found) = TOPICS.binary_search_by(|&(topic, _)| topic.cmp(&key)) {
        return Lookup::Page(&PAGES[usize::from(TOPICS[found].1)]);
    }
    // The keys that start with the topic's words are contiguous in the sorted table.
    let prefix = key + " ";
    let start = TOPICS.partition_point(|&(topic, _)| topic < prefix.as_str());
    let mut matches: Vec<u16> = TOPICS[start..]
        .iter()
        .take_while(|(topic, _)| topic.starts_with(&prefix))
        .map(|&(_, page)| page)
        .collect();
    matches.sort_unstable();
    matches.dedup();
    match matches.as_slice() {
        [] => Lookup::Missing,
        &[page] => Lookup::Page(&PAGES[usize::from(page)]),
        _ => Lookup::Several(
            matches
                .into_iter()
                .map(|page| &PAGES[usize::from(page)])
                .collect(),
        ),
    }
}

/**
 * The lookup key of a topic: ASCII upper case, words separated by single spaces.
 * `build.rs` builds the keys of [`TOPICS`] with the same rule.
 */
fn normalize(topic: &str) -> String {
    let mut key = String::with_capacity(topic.len());
    for word in topic.split_whitespace() {
        if !key.is_empty() {
            key.push(' ');
        }
        key.push_str(word);
    }
    key.make_ascii_uppercase();
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::console;
    use crate::input::{self, InputBuffer};
    use coordinator::Connection;
    use coordinator_sql::{TokenKind, tokenize};

    /**
     * The text under `heading` in `page`'s body, with its indentation, up to the
     * next heading; `None` when the page has no such heading.
     */
    fn section_text(page: &Page, heading: &str) -> Option<String> {
        let mut lines = page.body.lines().skip_while(|line| *line != heading);
        lines.next()?;
        Some(
            lines
                .take_while(|line| line.is_empty() || line.starts_with(' '))
                .collect::<Vec<_>>()
                .join("\n"),
        )
    }

    /** The page `lookup(topic)` opens, by name. */
    fn opens(topic: &str) -> &'static str {
        match lookup(topic) {
            Lookup::Page(page) => page.name,
            other => panic!("{topic:?} resolved to {other:?}"),
        }
    }

    #[test]
    fn topics_resolve_ignoring_case_and_spaces() {
        assert!(matches!(lookup(""), Lookup::Index));
        assert!(matches!(lookup("   "), Lookup::Index));
        assert_eq!(opens("select"), "SELECT");
        assert_eq!(opens("  Create \t Table "), "CREATE TABLE");
        assert_eq!(opens("HELP"), "help");
        // Aliases, and a prefix that names one page only.
        assert_eq!(opens("drop table"), "DROP");
        assert_eq!(opens("alter"), "ALTER TABLE");
        assert!(matches!(lookup("change"), Lookup::Missing));
        assert!(matches!(lookup("sel"), Lookup::Missing));
        assert!(matches!(lookup("no such topic"), Lookup::Missing));
    }

    #[test]
    fn shared_first_words_list_every_page() {
        let Lookup::Several(pages) = lookup("create") else {
            panic!("create is not ambiguous")
        };
        let names: Vec<_> = pages.iter().map(|page| page.name).collect();
        assert_eq!(
            names,
            [
                "CREATE DATABASE",
                "CREATE INDEX",
                "CREATE ROLE",
                "CREATE TABLE",
                "CREATE USER",
                "CREATE VIEW"
            ]
        );
    }

    #[test]
    fn every_name_and_alias_opens_its_page() {
        for (topic, index) in TOPICS {
            // build.rs and `normalize` must agree on the keys.
            assert_eq!(normalize(topic), topic);
            let Lookup::Page(found) = lookup(&topic.to_ascii_lowercase()) else {
                panic!("{topic} opens no page")
            };
            assert!(
                std::ptr::eq(found, &PAGES[usize::from(index)]),
                "{topic} opens {}",
                found.name
            );
        }
        for page in &PAGES {
            assert!(
                TOPICS
                    .iter()
                    .any(|&(topic, _)| topic == normalize(page.name)),
                "{} is not a topic",
                page.name
            );
        }
    }

    #[test]
    fn every_console_command_has_a_page() {
        for name in console::NAMES {
            let Lookup::Page(page) = lookup(name) else {
                panic!("no page for {name}")
            };
            assert_eq!((page.name, page.section), (*name, Section::Console));
        }
    }

    #[test]
    fn sql_examples_parse() {
        for page in PAGES
            .iter()
            .filter(|page| page.section == Section::Statement)
        {
            let examples = section_text(page, "EXAMPLES").expect("build.rs requires EXAMPLES");
            assert!(!examples.trim().is_empty(), "{}: empty EXAMPLES", page.name);
            if let Err(error) = coordinator_sql::parse(&examples) {
                panic!("{}: EXAMPLES do not parse: {error}\n{examples}", page.name);
            }
        }
    }

    /**
     * The console runs a statement as soon as a line completes it, so an example
     * broken over lines must break them where the statement is unfinished: typed
     * line by line, each example statement may run only at the line with its `;`.
     */
    #[test]
    fn sql_examples_run_as_typed_into_the_console() {
        for page in PAGES
            .iter()
            .filter(|page| page.section == Section::Statement)
        {
            let examples = section_text(page, "EXAMPLES").expect("build.rs requires EXAMPLES");
            let mut buffer = InputBuffer::default();
            for line in examples.lines() {
                buffer.push(&format!("{line}\n"));
                if input::terminated(buffer.as_str()) {
                    // The tokenizer skips comments, so a trailing `-- note` is fine.
                    let tokens = tokenize(buffer.as_str()).unwrap_or_default();
                    let last = tokens
                        .iter()
                        .rev()
                        .find(|token| !matches!(token.kind, TokenKind::Eof));
                    assert!(
                        last.is_some_and(|token| matches!(token.kind, TokenKind::Semicolon)),
                        "{}: the console runs this before its `;`:\n{}",
                        page.name,
                        buffer.as_str()
                    );
                    buffer.clear();
                }
            }
            assert!(
                !buffer.has_sql(),
                "{}: the last example is unfinished:\n{}",
                page.name,
                buffer.as_str()
            );
        }
    }

    /**
     * Run the manual against the public connection API. Each page owns its fixture:
     * DDL examples may change it, and later examples on that page observe those changes.
     */
    #[test]
    fn sql_examples_execute_against_the_documented_tables() {
        for page in PAGES
            .iter()
            .filter(|page| page.section == Section::Statement)
        {
            let mut db = Connection::open_in_memory().expect("open help example fixture");
            db.execute(
                "SET wait_for_mutations = 2; \
                 CREATE DATABASE archive; \
                 CREATE TABLE archive(id UInt64, name String, age UInt8) ORDER BY id; \
                 CREATE TABLE hits(page String, visits UInt64, day Date) ORDER BY page; \
                 INSERT INTO hits VALUES ('home', 2, '2026-02-01'), ('old', 0, '2025-12-31'); \
                 CREATE TABLE events(id UInt64, message String) ORDER BY id; \
                 INSERT INTO events VALUES (10, 'existing'); \
                 CREATE TABLE documents(id UInt64, content String) ORDER BY id; \
                 INSERT INTO documents VALUES (1, 'columnar database'); \
                 CREATE TABLE orders(user_id UInt64, status String, amount UInt64) ORDER BY user_id; \
                 INSERT INTO orders VALUES (1, 'paid', 10), (2, 'pending', 20); \
                 CREATE TABLE archive.orders(user_id UInt64, status String, amount UInt64) ORDER BY user_id; \
                 INSERT INTO archive.orders VALUES (3, 'paid', 30); \
                 CREATE TABLE emp(id UInt64, name String, boss Nullable(UInt64)) ORDER BY id; \
                 INSERT INTO emp VALUES (1, 'root', NULL), (2, 'child', 1), (3, 'leaf', 2)",
            )
            .unwrap_or_else(|error| panic!("{}: fixture failed: {error}", page.name));
            if page.name != "CREATE TABLE" {
                db.execute(
                    "CREATE TABLE users(id UInt64, name String, age UInt8 DEFAULT 0) ORDER BY id; \
                     INSERT INTO users VALUES (1, 'ann', 30), (2, 'bob', 95)",
                )
                .expect("create the documented users table");
            }
            if page.name == "RENAME TABLE" {
                db.execute("CREATE DATABASE analytics")
                    .expect("create rename destination database");
            }

            let examples = section_text(page, "EXAMPLES").expect("build.rs requires EXAMPLES");
            let mut buffer = InputBuffer::default();
            let mut executed = 0;
            for line in examples.lines() {
                buffer.push(&format!("{line}\n"));
                if !input::terminated(buffer.as_str()) {
                    continue;
                }
                db.query(buffer.as_str()).unwrap_or_else(|error| {
                    panic!(
                        "{}: EXAMPLES failed: {error}\n{}",
                        page.name,
                        buffer.as_str()
                    )
                });
                executed += 1;
                buffer.clear();
            }
            assert!(executed > 0, "{}: no examples executed", page.name);
            assert!(!buffer.has_sql(), "{}: unfinished example", page.name);
        }
    }
}
