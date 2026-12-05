/*!
 * The `SETTINGS` of a `TestLog` table.
 *
 * | Setting | Takes | Default | Meaning |
 * |---|---|---|---|
 * | `max_block_rows` | an integer from 1 to [`MAX_BLOCK_ROWS_LIMIT`] | [`DEFAULT_MAX_BLOCK_ROWS`] | The most rows a written block holds. A statement's rows are cut into blocks of this many; its last block holds the rest. |
 *
 * A setting given twice takes its last value, as the engine applies a `SETTINGS` list in
 * order; each value is checked.
 */

use coordinator_catalog::TableDef;
use coordinator_sql::{Literal, NumberValue, Setting, StorageClause};
use coordinator_storage::{invalid_setting_value, no_arguments, unknown_setting};
use coordinator_types::Result;

use super::{ENGINE_NAME, bad_definition};

/** The name of the setting of the most rows per written block. */
pub const MAX_BLOCK_ROWS: &str = "max_block_rows";

/**
 * The rows per block when `max_block_rows` is not set: small enough that the conformance
 * suite's larger tables span several blocks.
 */
pub const DEFAULT_MAX_BLOCK_ROWS: usize = 1024;

/**
 * The largest `max_block_rows`: it bounds the memory a write buffers and a read decodes
 * per column, and lets a block's row count be checked before it sizes an allocation.
 */
pub const MAX_BLOCK_ROWS_LIMIT: usize = 1 << 20;

/** The settings of one table, as its storage clause gives them. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    /** The most rows per written block. */
    pub max_block_rows: usize,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            max_block_rows: DEFAULT_MAX_BLOCK_ROWS,
        }
    }
}

/** Why a setting is refused, before the error is chosen for where it was met. */
enum Refusal<'s> {
    /** The engine has no setting of that name. */
    Unknown(&'s Setting),
    /** The setting does not take the value; the text says what it takes. */
    Invalid(&'s Setting, String),
}

impl Settings {
    /**
     * Check the storage clause of a new table, for `StorageEngine::validate`.
     *
     * # Returns
     *
     * The table's settings.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = TestLog(...)` has arguments.
     * * `UNKNOWN_SETTING` - `unknown setting <name> of table engine TestLog: <table>`.
     * * `INVALID_SETTING_VALUE` - `setting <name> of table engine TestLog takes <what>,
     *   not <value>: <table>`.
     *
     * # Examples
     *
     * ```ignore
     * // CREATE TABLE t (a Int64) ENGINE = TestLog SETTINGS max_block_rows = 0
     * let err = Settings::validate(&table, Some(&clause)).unwrap_err();
     * assert_eq!(err.error_code(), ErrorCode::InvalidSettingValue);
     * ```
     */
    pub fn validate(table: &TableDef, clause: Option<&StorageClause>) -> Result<Settings> {
        if let Some(clause) = clause {
            no_arguments(ENGINE_NAME, table, clause)?;
        }
        Settings::parse(clause).map_err(|refusal| match refusal {
            Refusal::Unknown(setting) => unknown_setting(ENGINE_NAME, table, setting),
            Refusal::Invalid(setting, takes) => {
                invalid_setting_value(ENGINE_NAME, table, setting, &takes)
            }
        })
    }

    /**
     * The settings of a table being opened, from the clause its definition keeps.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the kept clause is one `validate` refuses: the catalog no
     * longer holds what `CREATE TABLE` accepted.
     */
    pub fn of(table: &TableDef) -> Result<Settings> {
        let clause = table.storage.clause.as_ref();
        if clause
            .and_then(|c| c.engine.as_ref())
            .is_some_and(|engine| !engine.args.is_empty())
        {
            return Err(bad_definition(table, "engine arguments are kept"));
        }
        Settings::parse(clause).map_err(|refusal| match refusal {
            Refusal::Unknown(setting) => {
                bad_definition(table, format!("unknown setting {} is kept", setting.name))
            }
            Refusal::Invalid(setting, _) => bad_definition(
                table,
                format!(
                    "setting {} keeps the value {}",
                    setting.name,
                    literal_text(&setting.value)
                ),
            ),
        })
    }

    /** The settings `clause` gives, or the first one it gives that is refused. */
    fn parse(clause: Option<&StorageClause>) -> std::result::Result<Settings, Refusal<'_>> {
        let mut settings = Settings::default();
        for setting in clause.map_or(&[][..], |c| &c.settings[..]) {
            match setting.name.as_str() {
                MAX_BLOCK_ROWS => settings.max_block_rows = max_block_rows(setting)?,
                _ => return Err(Refusal::Unknown(setting)),
            }
        }
        Ok(settings)
    }
}

/** The value of a `max_block_rows` setting. */
fn max_block_rows(setting: &Setting) -> std::result::Result<usize, Refusal<'_>> {
    match &setting.value {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(rows) if (1..=MAX_BLOCK_ROWS_LIMIT as u64).contains(&rows) => {
                Ok(rows as usize)
            }
            _ => Err(Refusal::Invalid(
                setting,
                format!("an integer from 1 to {MAX_BLOCK_ROWS_LIMIT}"),
            )),
        },
        _ => Err(Refusal::Invalid(
            setting,
            format!("an integer from 1 to {MAX_BLOCK_ROWS_LIMIT}"),
        )),
    }
}

/** A setting's value as SQL writes it, for messages. */
fn literal_text(value: &Literal) -> String {
    match value {
        Literal::Null => "NULL".to_string(),
        Literal::Number(n) => n.text.clone(),
        Literal::Text(text) => format!("'{}'", text.replace('\'', "''")),
        Literal::Blob(bytes) => format!(
            "x'{}'",
            bytes.iter().map(|b| format!("{b:02X}")).collect::<String>()
        ),
        Literal::CurrentDate => "CURRENT_DATE".to_string(),
        Literal::CurrentTimestamp => "CURRENT_TIMESTAMP".to_string(),
        Literal::True => "true".to_string(),
        Literal::False => "false".to_string(),
    }
}
