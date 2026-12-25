/*!
 * Parser for online SQL backup and restore statements:
 * `BACKUP`, `RESTORE`, and destination specs (`File(...)`, `Disk(...)`, `S3(...)`, `R2(...)`).
 */

use coordinator_types::Result;

use crate::ast_backup::{
    BackupDestination, BackupStatement, BackupTarget, RestoreStatement, RestoreTarget,
};
use crate::ast_ddl::Setting;
use crate::ast_stmt::Statement;
use crate::keyword::Keyword;
use crate::parser::Parser;
use crate::token::TokenKind;

/**
 * Parse a standalone backup destination specification such as `File('/backups/b1')`,
 * `Disk('archive', '2026/01')`, `S3('conn', 'prefix')`, or `R2('r2://bucket/prefix')`.
 *
 * Used by the engine to parse `SETTINGS base_backup = '...'` values with the exact same
 * grammar as `BACKUP ... TO <destination>`.
 *
 * # Errors
 *
 * Returns `SYNTAX_ERROR` or `INCOMPLETE_INPUT` when the text is not a valid destination
 * specification or has trailing tokens.
 */
pub fn parse_backup_destination_text(sql: &str) -> Result<BackupDestination> {
    let mut parser = Parser::new(sql)?;
    let dest = parser.parse_backup_destination()?;
    if !parser.at_eof() {
        return parser.error("unexpected tokens after backup destination");
    }
    Ok(dest)
}

impl<'a> Parser<'a> {
    /**
     * Parse `BACKUP {TABLE [db.]t [PARTITION ...] | DATABASE db | ALL} TO <destination> [SETTINGS ...]`.
     *
     * # Errors
     *
     * Returns a parse error if the target, `TO`, destination, or optional `SETTINGS` clause is malformed.
     */
    pub(super) fn parse_backup(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // BACKUP

        let target = if self.eat_kw(Keyword::Table) {
            let name = self.parse_qualified_name()?;
            let partition = if self.eat_kw(Keyword::Partition) {
                Some(Box::new(self.parse_partition_target()?))
            } else {
                None
            };
            BackupTarget::Table { name, partition }
        } else if self.eat_kw(Keyword::Database) {
            let name = self.parse_ident()?;
            BackupTarget::Database { name }
        } else if self.eat_kw(Keyword::All) {
            BackupTarget::All
        } else {
            return self.error("expected TABLE, DATABASE, or ALL after BACKUP");
        };

        self.expect_kw(Keyword::To)?;
        let destination = self.parse_backup_destination()?;
        let settings = self.parse_backup_settings()?;
        Ok(Statement::Backup(Box::new(BackupStatement {
            target,
            destination,
            settings,
        })))
    }

    /**
     * Parse `RESTORE {TABLE [db.]t [AS [target_db.]target_t] [PARTITION ...] | DATABASE db [AS target_db] | ALL} FROM <destination> [SETTINGS ...]`.
     *
     * # Errors
     *
     * Returns a parse error if the target, `FROM`, destination, or optional `SETTINGS` clause is malformed.
     */
    pub(super) fn parse_restore(&mut self) -> Result<Statement> {
        self.mark_keyword(self.pos);
        self.bump(); // RESTORE

        let target = if self.eat_kw(Keyword::Table) {
            let name = self.parse_qualified_name()?;
            let mut target = if self.eat_kw(Keyword::As) {
                Some(self.parse_qualified_name()?)
            } else {
                None
            };
            let partition = if self.eat_kw(Keyword::Partition) {
                Some(Box::new(self.parse_partition_target()?))
            } else {
                None
            };
            if target.is_none() && self.eat_kw(Keyword::As) {
                target = Some(self.parse_qualified_name()?);
            }
            RestoreTarget::Table {
                name,
                target,
                partition,
            }
        } else if self.eat_kw(Keyword::Database) {
            let name = self.parse_ident()?;
            let target = if self.eat_kw(Keyword::As) {
                Some(self.parse_ident()?)
            } else {
                None
            };
            RestoreTarget::Database { name, target }
        } else if self.eat_kw(Keyword::All) {
            RestoreTarget::All
        } else {
            return self.error("expected TABLE, DATABASE, or ALL after RESTORE");
        };

        self.expect_kw(Keyword::From)?;
        let destination = self.parse_backup_destination()?;
        let settings = self.parse_backup_settings()?;
        Ok(Statement::Restore(Box::new(RestoreStatement {
            target,
            destination,
            settings,
        })))
    }

    /**
     * Parse a backup/restore destination specifier:
     * - `File('<path>')`
     * - `Disk('<disk_name>', '<subpath>')`
     * - `S3('<url>')`
     * - `S3('<connection_name>', '<prefix>')`
     * - `S3('<url>', '<access_key>', '<secret_key>')`
     * - `S3('<url>', '<access_key>', '<secret_key>', '<session_token>')`
     * - `R2(...)` with the same 1..=4 argument forms as `S3(...)`
     *
     * # Errors
     *
     * Returns a parse error on an unknown destination backend, non-string arguments, or an
     * invalid argument count.
     */
    pub(super) fn parse_backup_destination(&mut self) -> Result<BackupDestination> {
        let backend_pos = self.pos;
        let kind = match self.kind() {
            TokenKind::Ident => self.tokens[backend_pos].text(self.src),
            _ => {
                return self.error(
                    "expected backup destination File(...), Disk(...), S3(...), or R2(...)",
                );
            }
        };

        enum DestKind {
            File,
            Disk,
            S3,
            R2,
        }
        let dest_kind = if kind.eq_ignore_ascii_case("file") {
            DestKind::File
        } else if kind.eq_ignore_ascii_case("disk") {
            DestKind::Disk
        } else if kind.eq_ignore_ascii_case("s3") {
            DestKind::S3
        } else if kind.eq_ignore_ascii_case("r2") {
            DestKind::R2
        } else {
            return self
                .error("expected backup destination File(...), Disk(...), S3(...), or R2(...)");
        };
        self.mark_keyword(backend_pos);
        self.bump();

        self.expect(&TokenKind::LParen, "'(' after backup destination name")?;
        let mut args = Vec::new();
        if !self.check(&TokenKind::RParen) {
            loop {
                args.push(self.expect_str_lit()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(&TokenKind::RParen, "')' after backup destination arguments")?;

        match dest_kind {
            DestKind::File => {
                if args.len() != 1 {
                    return self.error_at(
                        backend_pos,
                        "File(...) backup destination expects exactly 1 string argument: File('<path>')",
                    );
                }
                Ok(BackupDestination::File {
                    path: args.remove(0),
                })
            }
            DestKind::Disk => {
                if args.len() != 2 {
                    return self.error_at(
                        backend_pos,
                        "Disk(...) backup destination expects exactly 2 string arguments: Disk('<disk>', '<subpath>')",
                    );
                }
                let subpath = args.remove(1);
                let disk = args.remove(0);
                Ok(BackupDestination::Disk { disk, subpath })
            }
            DestKind::S3 => Self::build_object_destination(self, backend_pos, false, args),
            DestKind::R2 => Self::build_object_destination(self, backend_pos, true, args),
        }
    }

    fn build_object_destination(
        &self,
        backend_pos: usize,
        is_r2: bool,
        mut args: Vec<String>,
    ) -> Result<BackupDestination> {
        let name = if is_r2 { "R2" } else { "S3" };
        match args.len() {
            1 => {
                let url = args.remove(0);
                Ok(if is_r2 {
                    BackupDestination::R2Inline {
                        url,
                        access_key: None,
                        secret_key: None,
                        session_token: None,
                    }
                } else {
                    BackupDestination::S3Inline {
                        url,
                        access_key: None,
                        secret_key: None,
                        session_token: None,
                    }
                })
            }
            2 => {
                let prefix = args.remove(1);
                let connection = args.remove(0);
                Ok(if is_r2 {
                    BackupDestination::R2Named { connection, prefix }
                } else {
                    BackupDestination::S3Named { connection, prefix }
                })
            }
            3 => {
                let secret_key = Some(args.remove(2));
                let access_key = Some(args.remove(1));
                let url = args.remove(0);
                Ok(if is_r2 {
                    BackupDestination::R2Inline {
                        url,
                        access_key,
                        secret_key,
                        session_token: None,
                    }
                } else {
                    BackupDestination::S3Inline {
                        url,
                        access_key,
                        secret_key,
                        session_token: None,
                    }
                })
            }
            4 => {
                let session_token = Some(args.remove(3));
                let secret_key = Some(args.remove(2));
                let access_key = Some(args.remove(1));
                let url = args.remove(0);
                Ok(if is_r2 {
                    BackupDestination::R2Inline {
                        url,
                        access_key,
                        secret_key,
                        session_token,
                    }
                } else {
                    BackupDestination::S3Inline {
                        url,
                        access_key,
                        secret_key,
                        session_token,
                    }
                })
            }
            _ => self.error_at(
                backend_pos,
                &format!("{name}(...) backup destination expects 1 to 4 string arguments"),
            ),
        }
    }

    /**
     * Parse optional trailing `SETTINGS name = literal, ...` or `SETTINGS (name = literal, ...)`
     * on `BACKUP` and `RESTORE` statements.
     */
    fn parse_backup_settings(&mut self) -> Result<Vec<Setting>> {
        if !self.at_ident_eq("settings") {
            return Ok(Vec::new());
        }
        self.mark_keyword(self.pos);
        self.bump();
        if self.eat(&TokenKind::LParen) {
            let settings = self.parse_setting_list()?;
            self.expect(&TokenKind::RParen, "')' after SETTINGS list")?;
            Ok(settings)
        } else {
            self.parse_setting_list()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Layout, PartitionTarget, format_statement, parse};

    #[test]
    fn parses_and_formats_backup_variants() {
        let cases = [
            (
                "BACKUP TABLE analytics.events PARTITION 202601 TO File('/backups/events_202601')",
                "BACKUP TABLE analytics.events PARTITION 202601 TO File('/backups/events_202601')",
            ),
            (
                "BACKUP TABLE events PARTITION ID '202601' TO Disk('archive', '2026/01') SETTINGS async = 1, max_concurrency = 8",
                "BACKUP TABLE events PARTITION ID '202601' TO Disk('archive', '2026/01') SETTINGS async = 1, max_concurrency = 8",
            ),
            (
                "BACKUP DATABASE analytics TO S3('prod_s3', 'daily/2026-12-24') SETTINGS (compression = 'zstd', verify_checksums = 1)",
                "BACKUP DATABASE analytics TO S3('prod_s3', 'daily/2026-12-24') SETTINGS compression = 'zstd', verify_checksums = 1",
            ),
            (
                "BACKUP ALL TO R2('r2://bucket/all', 'AK', 'SK', 'TOK')",
                "BACKUP ALL TO R2('r2://bucket/all', 'AK', 'SK', 'TOK')",
            ),
        ];

        for (sql, expected) in cases {
            let ast = parse(sql).unwrap_or_else(|e| panic!("failed to parse {sql}: {e}"));
            assert_eq!(ast.statements.len(), 1);
            let formatted = format_statement(&ast.statements[0], Layout::OneLine).unwrap();
            assert_eq!(formatted, expected);
            let reparsed = parse(&formatted).unwrap();
            assert_eq!(reparsed.statements[0], ast.statements[0]);
        }
    }

    #[test]
    fn parses_and_formats_restore_and_kill_backup() {
        let cases = [
            (
                "RESTORE TABLE analytics.events AS staging.events_copy PARTITION ID '202601' FROM S3('prod_s3', 'b1') SETTINGS mode = 'replace'",
                "RESTORE TABLE analytics.events AS staging.events_copy PARTITION ID '202601' FROM S3('prod_s3', 'b1') SETTINGS mode = 'replace'",
            ),
            (
                "RESTORE DATABASE analytics AS analytics_dr FROM Disk('archive', 'full')",
                "RESTORE DATABASE analytics AS analytics_dr FROM Disk('archive', 'full')",
            ),
            (
                "RESTORE ALL FROM File('/backups/full') SETTINGS allow_non_empty_tables = 1, structure_only = 0",
                "RESTORE ALL FROM File('/backups/full') SETTINGS allow_non_empty_tables = 1, structure_only = 0",
            ),
            ("KILL BACKUP 'job-42'", "KILL BACKUP 'job-42'"),
        ];

        for (sql, expected) in cases {
            let ast = parse(sql).unwrap_or_else(|e| panic!("failed to parse {sql}: {e}"));
            assert_eq!(ast.statements.len(), 1);
            let formatted = format_statement(&ast.statements[0], Layout::OneLine).unwrap();
            assert_eq!(formatted, expected);
            let reparsed = parse(&formatted).unwrap();
            assert_eq!(reparsed.statements[0], ast.statements[0]);
        }

        let ast = parse("BACKUP TABLE t PARTITION ID 'p1' TO S3('s3://b/p')").unwrap();
        let Statement::Backup(b) = &ast.statements[0] else {
            panic!("expected backup statement");
        };
        assert!(matches!(
            b.target,
            BackupTarget::Table {
                partition: Some(ref part),
                ..
            } if matches!(part.as_ref(), PartitionTarget::Id(id) if id == "p1")
        ));
        assert_eq!(
            b.destination,
            BackupDestination::S3Inline {
                url: "s3://b/p".to_string(),
                access_key: None,
                secret_key: None,
                session_token: None,
            }
        );
    }

    #[test]
    fn backup_destination_redacts_secrets_in_display_and_debug() {
        let dest = parse_backup_destination_text(
            "S3('s3://bucket/pfx', 'AKIA123', 'SUPERSECRET', 'TOKEN99')",
        )
        .unwrap();
        assert_eq!(dest.display_redacted(), "S3('s3://bucket/pfx')");
        let dbg = format!("{dest:?}");
        assert!(!dbg.contains("AKIA123"));
        assert!(!dbg.contains("SUPERSECRET"));
        assert!(!dbg.contains("TOKEN99"));
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn backup_and_restore_words_remain_usable_as_identifiers() {
        let ast = parse("SELECT backup, restore FROM backup").unwrap();
        assert_eq!(ast.statements.len(), 1);
    }

    #[test]
    fn rejects_invalid_destination_arity() {
        assert!(parse("BACKUP ALL TO File()").is_err());
        assert!(parse("BACKUP ALL TO File('/a', '/b')").is_err());
        assert!(parse("BACKUP ALL TO Disk('only_disk')").is_err());
        assert!(parse("BACKUP ALL TO S3()").is_err());
        assert!(parse("BACKUP ALL TO S3('a', 'b', 'c', 'd', 'e')").is_err());
        assert!(parse("BACKUP ALL TO Unknown('a')").is_err());
    }
}
