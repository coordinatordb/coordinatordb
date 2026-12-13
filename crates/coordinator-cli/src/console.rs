/*!
 * Console commands: the input lines `coordinator-db client` handles itself instead of
 * sending them to the server as SQL.
 *
 * A command is a whole line, in any case, optionally followed by `;` (typed out of
 * SQL habit). Every command has a page in the manual's console section; a unit
 * test in `help` checks that each of `NAMES` has one.
 *
 * * `help [TOPIC]` - shows the manual (see `help::man`). It is recognized only at
 *   the start of a statement, as `mysql` treats its named commands: inside an
 *   unfinished statement, `help` on its own line is SQL (a table or column named
 *   `help`).
 * * `exit` - leaves the console, also inside an unfinished statement.
 * * `import UPLOAD` - imports a file uploaded through Playground in this same SQL session.
 */

/**
 * The names of the console commands, as their manual pages are named. Add a new
 * command here as well as to [`recognize`].
 */
#[cfg(test)]
pub const NAMES: &[&str] = &["help", "exit", "import"];

/** A console command parsed from an input line. */
#[derive(Debug, PartialEq)]
pub enum ConsoleCommand<'a> {
    /** `help` with the rest of the line as the topic; empty for the index. */
    Help(&'a str),
    /** `exit`. */
    Exit,
    /** `import` with the opaque identifier returned by the Playground upload API. */
    Import(&'a str),
}

/**
 * Recognize a console command in an input line.
 *
 * # Parameters
 *
 * * `line` - the input line, with or without its newline.
 * * `statement_start` - `true` when no statement is being typed; `help` is a
 *   command only then.
 *
 * # Returns
 *
 * The command, or `None` when the line is SQL.
 *
 * # Examples
 *
 * ```text
 * recognize("help\n", true)              -> Some(Help(""))
 * recognize("HELP create table;", true)  -> Some(Help("create table"))
 * recognize("help\n", false)             -> None   (SQL: part of the statement)
 * recognize("Exit;", false)              -> Some(Exit)
 * recognize("exit 1", true)              -> None
 * ```
 */
pub fn recognize(line: &str, statement_start: bool) -> Option<ConsoleCommand<'_>> {
    let line = line.trim();
    let line = line.strip_suffix(';').unwrap_or(line).trim_end();
    if line.eq_ignore_ascii_case("exit") {
        return Some(ConsoleCommand::Exit);
    }
    let (word, topic) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
    let topic = topic.trim();
    if statement_start && word.eq_ignore_ascii_case("import") {
        if !topic.is_empty() && !topic.contains(char::is_whitespace) {
            return Some(ConsoleCommand::Import(topic));
        }
        return None;
    }
    (statement_start && word.eq_ignore_ascii_case("help")).then_some(ConsoleCommand::Help(topic))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_are_whole_lines_in_any_case() {
        assert_eq!(recognize("help\n", true), Some(ConsoleCommand::Help("")));
        assert_eq!(
            recognize("  HELP   create table ;\n", true),
            Some(ConsoleCommand::Help("create table"))
        );
        assert_eq!(
            recognize("help\tselect", true),
            Some(ConsoleCommand::Help("select"))
        );
        assert_eq!(recognize("exit", true), Some(ConsoleCommand::Exit));
        assert_eq!(recognize("EXIT;\n", true), Some(ConsoleCommand::Exit));
        assert_eq!(recognize("exit 1", true), None);
        assert_eq!(recognize("helper", true), None);
        assert_eq!(recognize("SELECT 1", true), None);
        assert_eq!(
            recognize("import abc123;", true),
            Some(ConsoleCommand::Import("abc123"))
        );
        assert_eq!(recognize("import abc 123", true), None);
        assert_eq!(recognize("import abc", false), None);
    }

    #[test]
    fn help_is_sql_inside_a_statement() {
        assert_eq!(recognize("help\n", false), None);
        assert_eq!(recognize("help select", false), None);
        // `exit` still works inside a statement.
        assert_eq!(recognize("exit\n", false), Some(ConsoleCommand::Exit));
    }
}
