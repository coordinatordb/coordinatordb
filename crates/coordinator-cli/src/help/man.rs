/*!
 * The manual in the layout of `man`, for the console's `help` command.
 *
 * A page has the `man` frame: a header line with the page reference on both sides
 * and the manual title in the middle, the generated `NAME` section, the body,
 * the generated `SEE ALSO` section, and a footer with the release. The index lists
 * every page by section with its summary. Everything fits in [`WIDTH`] columns.
 *
 * # Examples
 *
 * ```text
 * USE(sql)                     coordinator-db Manual                      USE(sql)
 *
 * NAME
 *        USE - set the current database
 *
 * SYNOPSIS
 *        USE database
 * ...
 *
 * SEE ALSO
 *        CREATE DATABASE(sql), SHOW(sql), SELECT(sql)
 *
 * coordinator-db 0.1.0                                                    USE(sql)
 * ```
 */

use super::{Lookup, Page, lookup, pages};
use crate::error_line::OneLine;
use crate::{PRODUCT, VERSION};
use coordinator::{Error, ErrorCode};
use std::fmt::Write as _;
use std::io::{self, Write};

/** The width of the rendered manual, in characters: the `man` default. */
pub const WIDTH: usize = 80;

/** The indentation of section text, as in `man`. */
const INDENT: &str = "       ";

pub use coordinator_output::Style;

/**
 * Print what `help TOPIC` shows: the index for an empty topic, the page the topic
 * names, or the list of pages that start with the topic's words (see
 * [`lookup`]). An unknown topic prints an `INVALID_ARGUMENT` error line to stderr,
 * `no manual entry for TOPIC`, as `man` does, and the session goes on.
 *
 * # Errors
 *
 * Writing to `out` fails.
 *
 * # Examples
 *
 * ```text
 * show("", Style::Plain, &mut out)?;        // the index
 * show("select", Style::Bold, &mut out)?;   // the SELECT page, bold headings
 * show("create", Style::Plain, &mut out)?;  // CREATE INDEX, CREATE TABLE, ...
 * show("nope", Style::Plain, &mut out)?;    // stderr: CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: ... no manual entry for nope ...
 * ```
 */
pub fn show(topic: &str, style: Style, out: &mut impl Write) -> io::Result<()> {
    let text = match lookup(topic) {
        Lookup::Index => index(style),
        Lookup::Page(page) => page_text(page, style),
        Lookup::Several(pages) => {
            let topic = topic.split_whitespace().collect::<Vec<_>>().join(" ");
            let mut text = format!("{topic} matches several pages:\n");
            list(&mut text, pages.iter().copied());
            text
        }
        Lookup::Missing => {
            let topic = topic.split_whitespace().collect::<Vec<_>>().join(" ");
            let message = format!("no manual entry for {topic}; type help for the list of topics");
            eprintln!(
                "{}",
                OneLine(Error::new(ErrorCode::InvalidArgument, message))
            );
            return Ok(());
        }
    };
    // One write: the page reaches the terminal in one piece.
    out.write_all(text.as_bytes())?;
    out.flush()
}

/**
 * Render one page.
 *
 * # Examples
 *
 * ```text
 * page_text(COMMIT, Style::Plain) -> "COMMIT(sql)   ...   COMMIT(sql)\n\nNAME\n       COMMIT - ..."
 * ```
 */
pub fn page_text(page: &Page, style: Style) -> String {
    let own = reference(page);
    let mut text = String::with_capacity(page.body.len() + 4 * WIDTH);
    text.push_str(&frame(&own, &format!("{PRODUCT} Manual"), &own));
    text.push_str("\n\n");
    heading(&mut text, "NAME", style);
    let _ = writeln!(text, "{INDENT}{} - {}\n", page.name, page.summary);
    // build.rs guarantees that a line at column 0 is a heading.
    for line in page.body.lines() {
        if line.is_empty() || line.starts_with(' ') {
            text.push_str(line);
            text.push('\n');
        } else {
            heading(&mut text, line, style);
        }
    }
    if !page.see_also.is_empty() {
        text.push('\n');
        heading(&mut text, "SEE ALSO", style);
        let pages = pages();
        let references: Vec<String> = page
            .see_also
            .iter()
            .map(|&index| reference(&pages[usize::from(index)]))
            .collect();
        wrap(&mut text, &references);
    }
    text.push('\n');
    text.push_str(&frame(&format!("{PRODUCT} {VERSION}"), "", &own));
    text.push('\n');
    text
}

/**
 * Render the index: every page by section, with its summary, and how to open one.
 *
 * # Examples
 *
 * ```text
 * coordinator-db Manual
 *
 * Console commands
 *        exit            leave the console
 *        ...
 *
 * SQL statements
 *        CHANGE TABLE     rename a table, change its columns or its settings
 *        ...
 *
 * Type help NAME to read a page, for example: help SELECT
 * ```
 */
pub fn index(style: Style) -> String {
    let pages = pages();
    let mut text = format!("{PRODUCT} Manual\n");
    // `PAGES` is sorted by section, so each section is one run.
    for run in pages.chunk_by(|a, b| a.section == b.section) {
        text.push('\n');
        heading(&mut text, run[0].section.title(), style);
        list(&mut text, run);
    }
    text.push_str("\nType help NAME to read a page, for example: help SELECT\n");
    text
}

/**
 * Append `name  summary` lines for `pages`, with the summaries aligned in one
 * column for the whole manual, so every list has the same layout.
 */
fn list<'a>(text: &mut String, pages: impl IntoIterator<Item = &'a Page>) {
    let column = self::pages()
        .iter()
        .map(|page| page.name.chars().count())
        .max()
        .unwrap_or(0)
        + 2;
    for page in pages {
        let _ = writeln!(text, "{INDENT}{:<column$}{}", page.name, page.summary);
    }
}

/** The `man` reference of a page: `SELECT(sql)`. */
fn reference(page: &Page) -> String {
    format!("{}({})", page.name, page.section.label())
}

/** Append a section heading line, in bold for [`Style::Bold`]. */
fn heading(text: &mut String, title: &str, style: Style) {
    style.push(text, title);
    text.push('\n');
}

/**
 * A header or footer line: `left` and `right` at the edges of [`WIDTH`] columns
 * and `center` in the middle. Parts too long to fit are kept apart by one space.
 *
 * # Examples
 *
 * ```text
 * frame("COMMIT(sql)", "coordinator-db Manual", "COMMIT(sql)")
 *     -> "COMMIT(sql)                  coordinator-db Manual                   COMMIT(sql)"
 * ```
 */
fn frame(left: &str, center: &str, right: &str) -> String {
    let used = left.chars().count() + center.chars().count() + right.chars().count();
    let free = WIDTH.saturating_sub(used);
    if center.is_empty() {
        return format!("{left}{:width$}{right}", "", width = free.max(1));
    }
    let before = (free / 2).max(1);
    let after = (free - free / 2).max(1);
    format!("{left}{:before$}{center}{:after$}{right}", "", "")
}

/** Append `items` separated by `, `, indented and wrapped at [`WIDTH`]. */
fn wrap(text: &mut String, items: &[String]) {
    let mut line = String::from(INDENT);
    for (index, item) in items.iter().enumerate() {
        let separator = if index + 1 < items.len() { "," } else { "" };
        if line.len() > INDENT.len()
            && line.chars().count() + 1 + item.chars().count() + separator.len() > WIDTH
        {
            text.push_str(line.trim_end());
            text.push('\n');
            line.clear();
            line.push_str(INDENT);
        }
        if line.len() > INDENT.len() {
            line.push(' ');
        }
        line.push_str(item);
        line.push_str(separator);
    }
    text.push_str(&line);
    text.push('\n');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_page_fits_the_width_with_a_full_frame() {
        for page in pages() {
            let text = page_text(page, Style::Plain);
            let lines: Vec<&str> = text.lines().collect();
            for line in &lines {
                assert!(
                    line.chars().count() <= WIDTH,
                    "{}: line wider than {WIDTH}: {line:?}",
                    page.name
                );
            }
            let reference = reference(page);
            let (header, footer) = (lines[0], lines[lines.len() - 1]);
            assert_eq!(header.chars().count(), WIDTH, "{header:?}");
            assert_eq!(footer.chars().count(), WIDTH, "{footer:?}");
            assert!(
                header.starts_with(&reference) && header.ends_with(&reference),
                "{header:?}"
            );
            assert!(
                footer.starts_with(&format!("{PRODUCT} {VERSION}")),
                "{footer:?}"
            );
            assert_eq!(
                lines[3],
                format!("{INDENT}{} - {}", page.name, page.summary)
            );
        }
    }

    #[test]
    fn page_has_the_man_layout() {
        let Lookup::Page(page) = lookup("use") else {
            panic!("no USE page")
        };
        let text = page_text(page, Style::Plain);
        assert!(text.starts_with("USE(sql)"), "{text}");
        assert!(text.contains("\nNAME\n       USE - "), "{text}");
        assert!(text.contains("\n\nSYNOPSIS\n       "), "{text}");
        assert!(text.contains("\n\nSEE ALSO\n       "), "{text}");
        assert!(
            !text.contains('\x1b'),
            "plain text has escape sequences: {text}"
        );
        let bold = page_text(page, Style::Bold);
        assert!(bold.contains("\n\x1b[1mSYNOPSIS\x1b[0m\n"), "{bold}");
    }

    #[test]
    fn index_lists_every_page_under_its_section() {
        let text = index(Style::Plain);
        assert!(
            text.contains("\nConsole commands\n") && text.contains("\nSQL statements\n"),
            "{text}"
        );
        for page in pages() {
            let line = text
                .lines()
                .find(|line| line.trim_start().starts_with(&format!("{} ", page.name)));
            assert!(
                line.is_some_and(|line| line.ends_with(page.summary)),
                "{} is not listed: {text}",
                page.name
            );
        }
        assert!(
            text.lines().all(|line| line.chars().count() <= WIDTH),
            "{text}"
        );
    }

    #[test]
    fn see_also_wraps_at_the_width() {
        let items: Vec<String> = (0..12)
            .map(|index| format!("PAGE NUMBER {index}(sql)"))
            .collect();
        let mut text = String::new();
        wrap(&mut text, &items);
        assert!(text.lines().count() > 1, "{text}");
        for line in text.lines() {
            assert!(
                line.starts_with(INDENT) && line.chars().count() <= WIDTH,
                "{line:?}"
            );
        }
        assert_eq!(text.matches(',').count(), items.len() - 1);
    }
}
