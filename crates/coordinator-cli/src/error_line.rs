/*!
 * Printing an error as exactly one line.
 *
 * An error message can quote its input: a table name, an option, a file path, a
 * manual topic. That text may hold a newline, which would split the error over
 * several lines (and in the server log could pass for another record), or a
 * terminal escape sequence, which the terminal would act on. [`OneLine`] prints the
 * text with every control character escaped, so each error stays one inert line.
 *
 * Every error the executable writes goes through [`OneLine`]: the client's lines,
 * the server's `Error` and `Fatal` log records, and the startup and argument
 * errors. The client and the server escape a server error the same way, so the
 * server log still holds exactly the line the client printed. The wire protocol
 * carries the text unchanged; escaping is a matter of printing.
 *
 * [`KeepLines`] is the same escaping for text that keeps its own lines: the SQL of
 * a query in the server log, where line feeds and tabs stay as they are.
 */

use std::fmt::{self, Write as _};

/**
 * Display `T` with every control character escaped as [`char::escape_default`]
 * writes it: `\n`, `\r`, `\t`, `\u{1b}`, and so on.
 *
 * Backslashes are kept as they are, unlike in result values (see `render`): a
 * backslash cannot break a line, and file paths in messages stay readable. Text
 * without control characters is written in one piece, without copying.
 *
 * # Examples
 *
 * ```text
 * eprintln!("{}", OneLine(&error));
 * // CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table a\nb
 * TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(line)));
 * ```
 */
pub struct OneLine<T>(pub T);

impl<T: fmt::Display> fmt::Display for OneLine<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            Escaper {
                out: formatter,
                escaped: char::is_control
            },
            "{}",
            self.0
        )
    }
}

/**
 * Display `T` as [`OneLine`] does, but with line feeds and tabs kept, so the text
 * keeps its lines and indentation while a carriage return or a terminal escape
 * sequence still cannot act on the terminal.
 *
 * # Examples
 *
 * ```text
 * format!("{}", KeepLines("SELECT 1\n\tFROM t\r\u{1b}[2J")) // "SELECT 1\n\tFROM t\\r\\u{1b}[2J"
 * ```
 */
pub struct KeepLines<T>(pub T);

impl<T: fmt::Display> fmt::Display for KeepLines<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let escaped = |c: char| c.is_control() && c != '\n' && c != '\t';
        write!(
            Escaper {
                out: formatter,
                escaped
            },
            "{}",
            self.0
        )
    }
}

/** Forwards text to a formatter with the characters `escaped` picks escaped. */
struct Escaper<'a, 'b, F> {
    out: &'a mut fmt::Formatter<'b>,
    escaped: F,
}

impl<F: Fn(char) -> bool> fmt::Write for Escaper<'_, '_, F> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut rest = text;
        while let Some(start) = rest.find(&self.escaped) {
            let (clean, tail) = rest.split_at(start);
            self.out.write_str(clean)?;
            let mut chars = tail.chars();
            let Some(control) = chars.next() else { break };
            write!(self.out, "{}", control.escape_default())?;
            rest = chars.as_str();
        }
        self.out.write_str(rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_characters_are_escaped_and_the_rest_is_kept() {
        assert_eq!(
            OneLine("Unknown table users").to_string(),
            "Unknown table users"
        );
        assert_eq!(
            OneLine("a\nClient 10.0.0.1:1: forged\r\t\u{1b}[31mred\u{85}").to_string(),
            "a\\nClient 10.0.0.1:1: forged\\r\\t\\u{1b}[31mred\\u{85}"
        );
        // Backslashes and non-ASCII text stay as they are.
        assert_eq!(
            OneLine("C:\\data\\café.db").to_string(),
            "C:\\data\\café.db"
        );
        // The adapter escapes what the inner `Display` writes, piece by piece.
        assert_eq!(OneLine(format_args!("{}\n{}", "x", 1)).to_string(), "x\\n1");
    }

    #[test]
    fn keep_lines_escapes_all_but_line_feeds_and_tabs() {
        assert_eq!(
            KeepLines("SELECT 1\n\tFROM t\r\n-- \u{1b}[2J\u{85}").to_string(),
            "SELECT 1\n\tFROM t\\r\n-- \\u{1b}[2J\\u{85}"
        );
    }
}
