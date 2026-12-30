/*!
 * The `SETTINGS` of a `MemoryStore` table: lower and upper bounds for its retained rows
 * and accounted column bytes.
 *
 * | Setting | Takes | Default | Meaning |
 * |---|---|---|---|
 * | `min_bytes` | 0 or more | 0 | A cap never drops blocks below this many bytes. |
 * | `max_bytes` | 0 or more | 0 (none) | Past this many bytes, the oldest blocks are dropped. |
 * | `min_rows` | 0 or more | 0 | A cap never drops blocks below this many rows. |
 * | `max_rows` | 0 or more | 0 (none) | Past this many rows, the oldest blocks are dropped. |
 *
 * A lower bound above its upper bound is rejected, so a positive `min_` needs a
 * corresponding `max_`. Only the four settings above are accepted. Blocks retain
 * their column encoding without compression. Repeated settings take their last value;
 * every supplied value is checked. How the caps drop blocks is in the
 * [crate documentation](crate#caps).
 */

use coordinator_catalog::TableDef;
use coordinator_sql::{Literal, NumberValue, Setting, StorageClause};
use coordinator_storage::{
    invalid_setting_value, no_arguments, setting_constraint, unknown_setting,
};
use coordinator_types::{Error, ErrorCode, Result};

use crate::{ENGINE_NAME, bad_definition};

/** The caps of one table, as its storage clause gives them; 0 is no cap. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Settings {
    /** The fewest bytes a cap leaves. */
    pub min_bytes: u64,
    /** The most bytes the table keeps after a commit that added blocks; 0 for no cap. */
    pub max_bytes: u64,
    /** The fewest rows a cap leaves. */
    pub min_rows: u64,
    /** The most rows the table keeps after a commit that added blocks; 0 for no cap. */
    pub max_rows: u64,
}

/** Why a setting is refused, before the error is chosen for where it was met. */
enum Refusal<'s> {
    /** The engine has no setting of that name. */
    Unknown(&'s Setting),
    /** The setting does not take the value. */
    Invalid(&'s Setting),
    /** A lower bound is above its upper bound: the names and values of both. */
    Constraint((&'static str, u64), (&'static str, u64)),
}

impl Settings {
    /**
     * Check the storage clause of a new table, or the one `ALTER TABLE ... MODIFY
     * SETTING` gives a table, for `StorageEngine::validate`.
     *
     * # Returns
     *
     * The table's settings.
     *
     * # Errors
     *
     * * `INVALID_ENGINE_ARGUMENTS` - `ENGINE = MemoryStore(...)` has arguments.
     * * `UNKNOWN_SETTING` - `unknown setting <name> of table engine MemoryStore: <table>`.
     * * `INVALID_SETTING_VALUE` - `setting <name> of table engine MemoryStore takes an integer
     *   from 0, not <value>: <table>`.
     * * `SETTING_CONSTRAINT_VIOLATION` - `setting min_rows of table engine MemoryStore
     *   cannot be higher than max_rows (5 > 0): <table>`, and the same of the
     *   bytes, checked first.
     *
     * # Examples
     *
     * ```ignore
     * // CREATE TABLE t (a Int64) ENGINE = MemoryStore SETTINGS min_rows = 5
     * let err = Settings::validate(&table, Some(&clause)).unwrap_err();
     * assert_eq!(err.error_code(), ErrorCode::SettingConstraintViolation);
     * ```
     */
    pub fn validate(table: &TableDef, clause: Option<&StorageClause>) -> Result<Settings> {
        if let Some(clause) = clause {
            no_arguments(ENGINE_NAME, table, clause)?;
        }
        let settings = Settings::parse(clause).map_err(|refusal| match refusal {
            Refusal::Unknown(setting) => unknown_setting(ENGINE_NAME, table, setting),
            Refusal::Invalid(setting) => {
                invalid_setting_value(ENGINE_NAME, table, setting, "an integer from 0")
            }
            Refusal::Constraint(min, max) => setting_constraint(ENGINE_NAME, table, min, max),
        })?;
        if settings.caps()
            && (!table.constraints.uniques.is_empty() || !table.constraints.foreign_keys.is_empty())
        {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "MemoryStore tables with UNIQUE or FOREIGN KEY constraints cannot use row or byte caps",
            ));
        }
        Ok(settings)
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
            Refusal::Invalid(setting) => bad_definition(
                table,
                format!("setting {} keeps a value it does not take", setting.name),
            ),
            Refusal::Constraint(min, max) => {
                bad_definition(table, format!("setting {} is kept above {}", min.0, max.0))
            }
        })
    }

    /** Whether any cap is set: a commit then may drop blocks. */
    pub fn caps(&self) -> bool {
        self.max_bytes != 0 || self.max_rows != 0
    }

    /**
     * Whether a table of `rows` rows and `bytes` bytes is past a cap: the condition under
     * which the engine drops its oldest block.
     */
    pub fn over(&self, rows: u64, bytes: u64) -> bool {
        (self.max_bytes != 0 && bytes > self.max_bytes)
            || (self.max_rows != 0 && rows > self.max_rows)
    }

    /** Whether a table of `rows` rows and `bytes` bytes is below a lower bound. */
    pub fn under(&self, rows: u64, bytes: u64) -> bool {
        bytes < self.min_bytes || rows < self.min_rows
    }

    /**
     * Whether `ALTER TABLE ... MODIFY SETTING` from these settings to `new` trims the
     * table at once, true when a newly active byte or row cap was previously off or is
     * lowered, or when a lower bound under an active cap is reduced.
     */
    pub fn trims_to(&self, new: &Settings) -> bool {
        (new.max_bytes != 0
            && (self.max_bytes == 0
                || new.max_bytes < self.max_bytes
                || new.min_bytes < self.min_bytes))
            || (new.max_rows != 0
                && (self.max_rows == 0
                    || new.max_rows < self.max_rows
                    || new.min_rows < self.min_rows))
    }

    /** The settings `clause` gives, or the first refusal. */
    fn parse(clause: Option<&StorageClause>) -> std::result::Result<Settings, Refusal<'_>> {
        let mut s = Settings::default();
        for setting in clause.map_or(&[][..], |c| &c.settings[..]) {
            let slot = match setting.name.as_str() {
                "min_bytes" => &mut s.min_bytes,
                "max_bytes" => &mut s.max_bytes,
                "min_rows" => &mut s.min_rows,
                "max_rows" => &mut s.max_rows,
                _ => return Err(Refusal::Unknown(setting)),
            };
            let value = match &setting.value {
                Literal::Number(n) => match n.value {
                    NumberValue::UInt64(v) => v,
                    _ => return Err(Refusal::Invalid(setting)),
                },
                _ => return Err(Refusal::Invalid(setting)),
            };
            *slot = value;
        }
        // Validate byte limits first, then row limits, for deterministic errors.
        if s.min_bytes > s.max_bytes {
            return Err(Refusal::Constraint(
                ("min_bytes", s.min_bytes),
                ("max_bytes", s.max_bytes),
            ));
        }
        if s.min_rows > s.max_rows {
            return Err(Refusal::Constraint(
                ("min_rows", s.min_rows),
                ("max_rows", s.max_rows),
            ));
        }
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_sql::{Statement, parse};

    fn clause(settings: &str) -> StorageClause {
        let sql = format!("CREATE TABLE t(a Int64) ENGINE = MemoryStore SETTINGS {settings}");
        let Statement::CreateTable(stmt) = &parse(&sql).unwrap().statements[0] else {
            unreachable!()
        };
        stmt.storage.clone().unwrap()
    }

    #[test]
    fn every_setting_is_read_and_the_last_value_wins() {
        let c = clause(
            "min_bytes = 1, max_bytes = 2, min_rows = 3, max_rows = 4, \
             max_rows = 5",
        );
        let s = Settings::parse(Some(&c)).ok().unwrap();
        assert_eq!(
            s,
            Settings {
                min_bytes: 1,
                max_bytes: 2,
                min_rows: 3,
                max_rows: 5
            }
        );
        assert_eq!(Settings::parse(None).ok().unwrap(), Settings::default());
        assert!(!Settings::default().caps());
    }

    #[test]
    fn refusals() {
        for text in ["max_rows = -1", "max_rows = 1.5", "max_bytes = 'big'"] {
            assert!(
                matches!(
                    Settings::parse(Some(&clause(text))),
                    Err(Refusal::Invalid(_))
                ),
                "{text}"
            );
        }
        for text in [
            "compress = 1",
            "max_rows_to_keep = 1",
            "merge_mode = 'replace'",
        ] {
            assert!(
                matches!(
                    Settings::parse(Some(&clause(text))),
                    Err(Refusal::Unknown(_))
                ),
                "{text}"
            );
        }
        // A lower bound needs its upper bound; the bytes are checked first.
        let both = clause("min_rows = 5, min_bytes = 7");
        assert!(matches!(
            Settings::parse(Some(&both)),
            Err(Refusal::Constraint(("min_bytes", 7), ("max_bytes", 0)))
        ));
        let rows = clause("min_rows = 5, max_rows = 4");
        assert!(matches!(
            Settings::parse(Some(&rows)),
            Err(Refusal::Constraint(("min_rows", 5), ("max_rows", 4)))
        ));
    }

    #[test]
    fn the_alter_rule_of_reference() {
        let capped = Settings {
            max_rows: 10,
            max_bytes: 100,
            ..Settings::default()
        };
        // A cap that was off trims; so does a lowered one; a raised one does not.
        assert!(Settings::default().trims_to(&capped));
        assert!(capped.trims_to(&Settings {
            max_rows: 9,
            ..capped
        }));
        assert!(!capped.trims_to(&Settings {
            max_rows: 11,
            max_bytes: 100,
            ..capped
        }));
        // Raising a single configured cap while the other cap stays off must not trim.
        let rows_only = Settings {
            max_rows: 10,
            ..Settings::default()
        };
        assert!(!rows_only.trims_to(&Settings {
            max_rows: 20,
            ..Settings::default()
        }));
        // Disabling caps (setting them back to 0) must not trim.
        assert!(!capped.trims_to(&Settings::default()));
        assert!(!capped.trims_to(&Settings {
            max_rows: 10,
            max_bytes: 0,
            ..capped
        }));
        assert!(capped.over(11, 0) && capped.over(0, 101) && !capped.over(10, 100));
        assert!(
            Settings {
                min_rows: 4,
                ..capped
            }
            .under(3, 1000)
        );
    }
}
