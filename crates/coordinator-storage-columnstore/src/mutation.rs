/*!
 * The mutation queue of a `ColumnStore` table, in the manner of `ColumnStore`: a
 * mutation takes a number from the table's block counter and has a file in the table's directory,
 * `mutation_<number>.txt`:
 *
 * ```text
 * format version: 2
 * create time: 2026-11-01 23:51:45
 * current database: default
 * commands: (DELETE WHERE a = 5), (UPDATE b = \'x\' WHERE a = 6)
 * ```
 *
 * The `commands` line holds each command's text in parentheses, the whole line escaped so that it
 * stays one line (`\` and `'` with a backslash, a line feed as `\n`). A part reaches the mutations
 * above its data version one by one ([`crate::mutate`]), and a mutation is done when no active
 * part is below it. A restart reads what a mutation does from its file: a change of columns says
 * everything in its text; a change of rows must be compiled, which the connection opening the
 * database does.
 */

use std::sync::Arc;

use coordinator_files::FileStore;
use coordinator_sql::{AlterCommand, Statement, parse};
use coordinator_storage::{ColumnCommand, DataProgram, MutationBody, TtlProgram};
use coordinator_types::time::CivilDate;
use coordinator_types::{DataType, Error, Result};

use crate::part::{part_dir, table_dir};

/** The start of the name of a mutation's file. */
const FILE_PREFIX: &str = "mutation_";

/** Escape `\\`, `\t`, `\n`, and `\r` for single-line structured headers in `mutation_<N>.txt`. */
fn push_escaped_field(value: &str, out: &mut String) {
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            other => out.push(other),
        }
    }
}

fn unescape_field(input: &str) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('\\') => out.push('\\'),
                Some('t') => out.push('\t'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                _ => return Err(Error::format("invalid escape in mutation header")),
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

/** The end of the name of a mutation's file. */
const FILE_SUFFIX: &str = ".txt";

/** What a mutation does. */
#[derive(Clone)]
pub enum Body {
    /** Rebuild or clear the generation chosen when the statement was accepted. */
    Index { id: u128, materialize: bool },
    /** It changes columns. */
    Columns(Vec<ColumnCommand>),
    /** It changes rows, compiled. */
    Data(Arc<DataProgram>),
    /** It applies lifecycle rules, compiled. */
    Ttl(Arc<TtlProgram>),
    /** It changes rows, and a restart has not compiled it yet. */
    Uncompiled,
    /** Its text no longer compiles: it fails on every part until it is killed. */
    Invalid(Error),
}

/** The latest failure of a mutation on a part. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutationFail {
    /** The part it failed on. */
    pub part: String,
    /** When, in seconds since the Unix epoch. */
    pub time: u64,
    /** The error's message, the way the engine's `getCurrentExceptionMessage` shows it. */
    pub reason: String,
    /** The name of the error's code. */
    pub code: String,
}

/** One mutation of a table's queue. */
pub struct MutationEntry {
    /** Its number. */
    pub version: u64,
    /** When it was submitted, in seconds since the Unix epoch. */
    pub create_time: u64,
    /** The text of each command. */
    pub texts: Vec<String>,
    /** The submitting session's database, for recompilation after a restart. */
    pub current_database: String,
    /** What it does. */
    pub body: Body,
    /** The catalog has what it goes with: nothing runs it, or plans around it, before. */
    pub committed: bool,
    /** No active part is below it. */
    pub done: bool,
    /** When it was done, in seconds since the Unix epoch; 0 when not, or after a restart. */
    pub finish_time: u64,
    /** Its latest failure, until the part it failed on gets past it. */
    pub fail: Option<MutationFail>,
    /**
     * The table's columns before it, for one that changes them: a statement that planned over
     * these columns does not see the mutation, or those after it.
     */
    pub before: Option<Arc<Vec<(String, DataType)>>>,
    /** The shape to restore atomically if the column mutation's catalog rolls back. */
    pub before_shape: Option<Arc<crate::parts::TableShape>>,
}

impl MutationEntry {
    /** The name of its file, which is also its id in `system.table_changes`. */
    pub fn id(&self) -> String {
        file_name(self.version)
    }
}

/** The file of mutation `version`. */
pub fn file_name(version: u64) -> String {
    format!("{FILE_PREFIX}{version}{FILE_SUFFIX}")
}

/** The number in the name of a mutation's file; `None` for any other name. */
pub fn version_of_file(name: &str) -> Option<u64> {
    let digits = name.strip_prefix(FILE_PREFIX)?.strip_suffix(FILE_SUFFIX)?;
    let version: u64 = digits.parse().ok()?;
    (file_name(version) == name).then_some(version)
}

/**
 * A number of seconds since the Unix epoch as `YYYY-MM-DD hh:mm:ss`, in UTC: a mutation's file
 * says when it was made, and no server time zone takes part in that.
 */
fn format_time(seconds: u64) -> String {
    let date = CivilDate::from_days((seconds / 86_400) as i64);
    let time = seconds % 86_400;
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        date.year,
        date.month,
        date.day,
        time / 3600,
        time / 60 % 60,
        time % 60
    )
}

/** The seconds since the Unix epoch of a `YYYY-MM-DD hh:mm:ss` from [`format_time`]. */
fn parse_time(text: &str) -> Option<u64> {
    let field = |range: std::ops::Range<usize>| text.get(range)?.parse::<u64>().ok();
    if text.len() != 19 {
        return None;
    }
    let (year, month, day) = (field(0..4)?, field(5..7)?, field(8..10)?);
    let days = CivilDate {
        year: year as i32,
        month: month as u8,
        day: day as u8,
    }
    .to_days();
    Some(
        u64::try_from(days).ok()? * 86_400
            + field(11..13)? * 3600
            + field(14..16)? * 60
            + field(17..19)?,
    )
}

/** `text` as one line: escape backslashes, quotes, and both line-ending characters. */
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

/** The text [`escape`] escaped; `None` for a stray backslash. */
fn unescape(line: &str) -> Option<String> {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next()? {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            other => out.push(other),
        }
    }
    Some(out)
}

/**
 * Each command of a `commands` line: the text in each of its top-level parentheses. Quoted
 * strings/identifiers and SQL comments (`-- ...`, `# ...`, `#!...`, and nested `/* ... */`)
 * may hold arbitrary parentheses or quotes without breaking command boundaries.
 */
fn split_commands(line: &str) -> Option<Vec<String>> {
    let mut commands = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    let mut quote: Option<char> = None;
    let mut block_comment = 0usize;
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if block_comment > 0 {
            if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                block_comment += 1;
                i += 2;
            } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                block_comment -= 1;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if let Some(open) = quote {
            let c = line[i..].chars().next()?;
            i += c.len_utf8();
            if c == '\\' {
                let escaped = line[i..].chars().next()?;
                i += escaped.len_utf8();
            } else if c == open {
                quote = None;
            }
            continue;
        }
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            block_comment = 1;
            i += 2;
            continue;
        }
        if (bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-'))
            || (bytes[i] == b'#' && matches!(bytes.get(i + 1), Some(b' ' | b'!')))
        {
            if let Some(nl) = bytes[i + 2..].iter().position(|&b| b == b'\n') {
                i += 2 + nl + 1;
                continue;
            }
            // A trailing single-line comment on the last command has no newline before the
            // wrapper's closing `)` at the very end of `line`.
            if depth == 1 && bytes.last() == Some(&b')') {
                commands.push(line[start..bytes.len() - 1].to_string());
                depth = 0;
                break;
            }
            return None;
        }
        let c = line[i..].chars().next()?;
        match c {
            '\'' | '"' | '`' => quote = Some(c),
            '(' => {
                if depth == 0 {
                    start = i + 1;
                }
                depth += 1;
            }
            ')' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    commands.push(line[start..i].to_string());
                }
            }
            _ => {}
        }
        i += c.len_utf8();
    }
    (depth == 0 && quote.is_none() && block_comment == 0).then_some(commands)
}

/** The bytes of the file of a mutation. */
fn file_text(create_time: u64, texts: &[String], current_database: &str) -> String {
    let commands = texts
        .iter()
        .map(|text| format!("({text})"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "format version: 2\ncreate time: {}\ncurrent database: {}\ncommands: {}\n",
        format_time(create_time),
        escape(current_database),
        escape(&commands)
    )
}

/**
 * The time and the commands of a mutation's file.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when `bytes` is not such a file.
 */
fn parse_file(name: &str, bytes: &[u8]) -> Result<(u64, Vec<String>, String)> {
    let bad = || Error::format(format!("mutation file {name} is damaged"));
    let text = std::str::from_utf8(bytes).map_err(|_| bad())?;
    let mut lines = text.lines();
    if lines.next() != Some("format version: 2") {
        return Err(bad());
    }
    let time = lines
        .next()
        .and_then(|line| line.strip_prefix("create time: "))
        .and_then(parse_time)
        .ok_or_else(bad)?;
    let current_database = lines
        .next()
        .and_then(|line| line.strip_prefix("current database: "))
        .and_then(unescape)
        .ok_or_else(bad)?;
    let commands = lines
        .next()
        .and_then(|line| line.strip_prefix("commands: "))
        .and_then(unescape)
        .ok_or_else(bad)?;
    if lines.next().is_some() {
        return Err(bad());
    }
    Ok((
        time,
        split_commands(&commands).ok_or_else(bad)?,
        current_database,
    ))
}

/**
 * Write the file of mutation `version`: under a temporary name, synced, and renamed, as
 * atomic mutation-file publication does, so a crash leaves it whole or not at all.
 *
 * # Returns
 *
 * `None` when every requested sync succeeded, or the directory-sync error after the
 * rename committed the file. The caller must remember the published mutation before
 * reporting that error: a restart will find the same file.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store; nothing is left under the file's name then.
 */
#[allow(clippy::too_many_arguments)]
pub fn write_file(
    files: &dyn FileStore,
    table_id: u128,
    version: u64,
    create_time: u64,
    texts: &[String],
    current_database: &str,
    sync_dir: bool,
    body: Option<&MutationBody>,
) -> Result<Option<Error>> {
    let dir = table_dir(table_id);
    if !files.exists(&dir)? {
        files.create_dir(&dir)?;
    }
    let tmp = part_dir(table_id, &format!("tmp_{}", file_name(version)));
    let file = files.create(&tmp)?;
    let mut text = String::new();
    match body {
        Some(MutationBody::Index { id, materialize }) => {
            let action = if *materialize { "build" } else { "clear" };
            text.push_str(&format!("index action: {action} {id:032x}\n"));
        }
        Some(MutationBody::Columns(commands)) => {
            for command in commands {
                match command {
                    ColumnCommand::Drop(name) => {
                        text.push_str("column drop: ");
                        push_escaped_field(name, &mut text);
                        text.push('\n');
                    }
                    ColumnCommand::Rename { from, to } => {
                        text.push_str("column rename: ");
                        push_escaped_field(from, &mut text);
                        text.push('\t');
                        push_escaped_field(to, &mut text);
                        text.push('\n');
                    }
                    ColumnCommand::Modify { name, ty } => {
                        text.push_str("column modify: ");
                        push_escaped_field(name, &mut text);
                        text.push('\t');
                        push_escaped_field(&ty.to_string(), &mut text);
                        text.push('\n');
                    }
                    ColumnCommand::DropIndex(id) => {
                        text.push_str(&format!("retire index: {id:032x}\n"))
                    }
                    ColumnCommand::BuildIndex(id) => {
                        text.push_str(&format!("rebuild index: {id:032x}\n"))
                    }
                }
            }
        }
        _ => {}
    }
    text.push_str(&file_text(create_time, texts, current_database));
    file.write_all_at(text.as_bytes(), 0)?;
    file.sync()?;
    drop(file);
    files.rename_new(&tmp, &part_dir(table_id, &file_name(version)))?;
    Ok(if sync_dir {
        files.sync_dir(&dir).err()
    } else {
        None
    })
}

/**
 * Remove the file of mutation `version`.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store.
 */
pub fn remove_file(files: &dyn FileStore, table_id: u128, version: u64) -> Result<()> {
    files.remove_file(&part_dir(table_id, &file_name(version)))
}

/**
 * The entry of the mutation in the table's file `name`, as a restart finds it.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a file that is not a mutation's; `IO_ERROR` from the file store.
 */
pub fn read_file(
    files: &dyn FileStore,
    table_id: u128,
    version: u64,
    name: &str,
) -> Result<MutationEntry> {
    let file = files.open(&part_dir(table_id, name))?;
    let mut bytes = vec![0; file.len()? as usize];
    file.read_exact_at(&mut bytes, 0)?;
    let mut input =
        std::str::from_utf8(&bytes).map_err(|_| Error::format("invalid mutation file encoding"))?;
    let parse_id = |text: &str| {
        u128::from_str_radix(text, 16)
            .map_err(|_| Error::format("invalid index identity in mutation file"))
    };
    let mut explicit_columns = Vec::new();
    let mut has_column_header = false;
    let mut index_commands = Vec::new();
    let mut action = None;
    while let Some((line, rest)) = input.split_once('\n') {
        if let Some(text) = line.strip_prefix("column drop: ") {
            has_column_header = true;
            explicit_columns.push(ColumnCommand::Drop(unescape_field(text)?));
        } else if let Some(text) = line.strip_prefix("column rename: ") {
            let (from, to) = text
                .split_once('\t')
                .ok_or_else(|| Error::format("invalid rename column mutation header"))?;
            has_column_header = true;
            explicit_columns.push(ColumnCommand::Rename {
                from: unescape_field(from)?,
                to: unescape_field(to)?,
            });
        } else if let Some(text) = line.strip_prefix("column modify: ") {
            let (name, ty_name) = text
                .split_once('\t')
                .ok_or_else(|| Error::format("invalid modify column mutation header"))?;
            let ty_str = unescape_field(ty_name)?;
            let ty = DataType::from_name(&ty_str).map_err(|_| {
                Error::format(format!("invalid column type '{ty_str}' in mutation"))
            })?;
            has_column_header = true;
            explicit_columns.push(ColumnCommand::Modify {
                name: unescape_field(name)?,
                ty,
            });
        } else if let Some(text) = line.strip_prefix("retire index: ") {
            let cmd = ColumnCommand::DropIndex(parse_id(text)?);
            explicit_columns.push(cmd.clone());
            index_commands.push(cmd);
        } else if let Some(text) = line.strip_prefix("rebuild index: ") {
            let cmd = ColumnCommand::BuildIndex(parse_id(text)?);
            explicit_columns.push(cmd.clone());
            index_commands.push(cmd);
        } else if let Some(text) = line.strip_prefix("index action: ") {
            let (operation, id) = text
                .split_once(' ')
                .ok_or_else(|| Error::format("invalid index mutation"))?;
            let materialize = match operation {
                "build" => true,
                "clear" => false,
                _ => return Err(Error::format("unknown index mutation operation")),
            };
            action = Some(Body::Index {
                id: parse_id(id)?,
                materialize,
            });
        } else {
            break;
        }
        input = rest;
    }
    let (create_time, texts, current_database) = parse_file(name, input.as_bytes())?;
    let body = if let Some(action) = action {
        if !index_commands.is_empty() {
            return Err(Error::format("index change without a schema mutation"));
        }
        action
    } else if has_column_header {
        Body::Columns(explicit_columns)
    } else {
        let mut parsed = body_of_texts(&texts);
        if !index_commands.is_empty() {
            match &mut parsed {
                Body::Columns(columns) => columns.extend(index_commands),
                // Alias-only or multi-command schema mutations (e.g. `MODIFY COLUMN a ALIAS ...`
                // without an explicit type, or `ADD COLUMN` + alias index rebuild) emit only
                // `retire index:` / `rebuild index:` headers; preserve them instead of failing
                // startup recovery.
                Body::Invalid(_) | Body::Uncompiled => {
                    parsed = Body::Columns(index_commands);
                }
                _ => return Err(Error::format("index change without a schema mutation")),
            }
        }
        parsed
    };
    Ok(MutationEntry {
        version,
        create_time,
        texts,
        current_database,
        body,
        committed: true,
        done: false,
        finish_time: 0,
        fail: None,
        before: None,
        before_shape: None,
    })
}

/**
 * What commands written as `texts` do: a change of columns reads whole from them. A text that does
 * not parse makes the mutation [`Body::Invalid`]; no statement that was accepted writes one, so it
 * comes from an older process or an edit by hand.
 */
fn body_of_texts(texts: &[String]) -> Body {
    let mut columns = Vec::new();
    for text in texts {
        let sql = format!("ALTER TABLE t {text}");
        let commands = match parse(&sql) {
            Ok(script) => match script.statements.into_iter().next() {
                Some(Statement::AlterTable(alter)) => alter.commands,
                _ => {
                    return Body::Invalid(Error::format(format!(
                        "mutation command {text} is not one"
                    )));
                }
            },
            Err(e) => return Body::Invalid(e),
        };
        for command in commands {
            match command {
                AlterCommand::DropIndex { .. }
                | AlterCommand::AddIndex { .. }
                | AlterCommand::DropProjection { .. }
                | AlterCommand::AddProjection { .. } => {}
                AlterCommand::DropColumn { name, .. } => columns.push(ColumnCommand::Drop(name)),
                AlterCommand::RenameColumn { from, to, .. } => {
                    columns.push(ColumnCommand::Rename { from, to })
                }
                AlterCommand::ModifyColumn { def, .. } => {
                    let Some(ty) = def
                        .type_name
                        .as_deref()
                        .and_then(|name| DataType::from_name(name).ok())
                    else {
                        return Body::Invalid(Error::format(format!(
                            "mutation command {text} has no type"
                        )));
                    };
                    columns.push(ColumnCommand::Modify { name: def.name, ty });
                }
                _ => return Body::Uncompiled,
            }
        }
    }
    Body::Columns(columns)
}

impl From<MutationBody> for Body {
    fn from(body: MutationBody) -> Body {
        match body {
            MutationBody::Index { id, materialize } => Body::Index { id, materialize },
            MutationBody::Columns(commands) => Body::Columns(commands),
            MutationBody::Data(program) => Body::Data(program),
            MutationBody::Ttl(program) => Body::Ttl(program),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;

    #[test]
    fn a_file_reads_back() {
        let texts = vec![
            "UPDATE s = 'o\\'k\n2' WHERE a = 1".to_string(),
            "DELETE WHERE s = 'q)'".to_string(),
        ];
        let text = file_text(1_793_577_105, &texts, "default");
        assert_eq!(
            text,
            "format version: 2\ncreate time: 2026-11-01 23:51:45\ncurrent database: default\ncommands: (UPDATE s = \\'o\\\\\\'k\\n2\\' WHERE a = 1), (DELETE WHERE s = \\'q)\\')\n"
        );
        assert_eq!(
            parse_file("mutation_2.txt", text.as_bytes()).unwrap(),
            (1_793_577_105, texts, "default".to_string())
        );
    }

    #[test]
    fn mutation_commands_with_sql_comments_and_cr_column_names_round_trip() {
        let texts = vec![
            "UPDATE s = 'ok' /* nested /* ) don't ( */ */ WHERE a = 1".to_string(),
            "DELETE WHERE a = 1 -- remove (stale)\nAND b = 2".to_string(),
            "DELETE WHERE c = 3 -- trailing (comment with 'quote')".to_string(),
        ];
        let text = file_text(1_793_577_105, &texts, "default");
        assert_eq!(
            parse_file("mutation_9.txt", text.as_bytes()).unwrap(),
            (1_793_577_105, texts, "default".to_string())
        );

        let files = MemFiles::new();
        let columns = vec![ColumnCommand::Rename {
            from: "col\rwith\tcr".into(),
            to: "col_new".into(),
        }];
        write_file(
            &files,
            7,
            10,
            100,
            &["RENAME COLUMN \"col\rwith\tcr\" TO col_new".into()],
            "default",
            true,
            Some(&MutationBody::Columns(columns.clone())),
        )
        .unwrap();
        let reopened = read_file(&files, 7, 10, &file_name(10)).unwrap();
        let Body::Columns(actions) = reopened.body else {
            panic!("expected schema mutation")
        };
        assert_eq!(actions, columns);
    }

    #[test]
    fn the_database_context_keeps_quoted_names_and_line_endings() {
        let database = "quoted\\name'\n\r";
        let text = file_text(1_793_577_105, &["DELETE WHERE 0".into()], database);
        let (_, commands, context) = parse_file("mutation_2.txt", text.as_bytes()).unwrap();
        assert_eq!(context, database);
        assert_eq!(commands, ["DELETE WHERE 0"]);
        assert_eq!(text.lines().count(), 4);
    }

    #[test]
    fn damaged_files_are_refused() {
        for text in [
            "",
            "format version: 2\n",
            "format version: 1\ncreate time: x\ncommands: \n",
            "format version: 1\ncreate time: 2026-11-02 00:31:45\ncommands: (a\n",
        ] {
            assert_eq!(
                parse_file("m", text.as_bytes()).unwrap_err().error_code(),
                coordinator_types::ErrorCode::FormatError,
                "{text}"
            );
        }
    }

    #[test]
    fn only_canonical_names_are_mutation_files() {
        assert_eq!(version_of_file("mutation_12.txt"), Some(12));
        for name in [
            "mutation_012.txt",
            "mutation_.txt",
            "mutation_1.txt.tmp",
            "tmp_mutation_1.txt",
            "all_1_1_0",
        ] {
            assert_eq!(version_of_file(name), None, "{name}");
        }
    }

    #[test]
    fn a_change_of_columns_reads_whole_from_its_text() {
        let texts = vec![
            "DROP COLUMN c".to_string(),
            "RENAME COLUMN a TO b".to_string(),
            "MODIFY COLUMN `d` Nullable(UInt8)".to_string(),
        ];
        let Body::Columns(commands) = body_of_texts(&texts) else {
            panic!("columns")
        };
        assert_eq!(
            commands,
            [
                ColumnCommand::Drop("c".to_string()),
                ColumnCommand::Rename {
                    from: "a".to_string(),
                    to: "b".to_string()
                },
                ColumnCommand::Modify {
                    name: "d".to_string(),
                    ty: DataType::from_name("Nullable(UInt8)").unwrap()
                },
            ]
        );
        assert!(matches!(
            body_of_texts(&["DELETE WHERE a = 1".to_string()]),
            Body::Uncompiled
        ));
        assert!(matches!(
            body_of_texts(&["DROP".to_string()]),
            Body::Invalid(_)
        ));
    }

    #[test]
    fn index_work_reopens_with_the_original_generation() {
        let files = MemFiles::new();
        let build = MutationBody::Index {
            id: 11,
            materialize: true,
        };
        write_file(
            &files,
            7,
            3,
            100,
            &["REALIZE INDEX status".into()],
            "",
            true,
            Some(&build),
        )
        .unwrap();
        let entry = read_file(&files, 7, 3, &file_name(3)).unwrap();
        assert!(matches!(
            entry.body,
            Body::Index {
                id: 11,
                materialize: true
            }
        ));
        assert_eq!(entry.texts, ["REALIZE INDEX status"]);

        let convert = ColumnCommand::Modify {
            name: "c".into(),
            ty: DataType::UInt8,
        };
        let columns = vec![
            convert,
            ColumnCommand::DropIndex(11),
            ColumnCommand::BuildIndex(12),
        ];
        write_file(
            &files,
            7,
            4,
            100,
            &["MODIFY COLUMN c UInt8".into()],
            "",
            true,
            Some(&MutationBody::Columns(columns.clone())),
        )
        .unwrap();
        let reopened = read_file(&files, 7, 4, &file_name(4)).unwrap();
        let Body::Columns(actions) = reopened.body else {
            panic!("schema mutation")
        };
        assert_eq!(actions, columns);
    }

    #[test]
    fn a_file_is_written_whole_and_removed() {
        let files = MemFiles::new();
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007")
            .unwrap();
        assert!(
            write_file(
                &files,
                7,
                3,
                100,
                &["DROP COLUMN c".to_string()],
                "",
                true,
                None
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(
            files
                .list("store/000/00000000-0000-0000-0000-000000000007")
                .unwrap(),
            ["mutation_3.txt"]
        );
        let entry = read_file(&files, 7, 3, "mutation_3.txt").unwrap();
        assert_eq!(
            (entry.version, entry.create_time, entry.texts.len()),
            (3, 100, 1)
        );
        remove_file(&files, 7, 3).unwrap();
        assert!(
            files
                .list("store/000/00000000-0000-0000-0000-000000000007")
                .unwrap()
                .is_empty()
        );
    }
}
