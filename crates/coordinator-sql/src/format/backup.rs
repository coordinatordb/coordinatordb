/*! Canonical SQL formatting for `BACKUP`, `RESTORE`, and `KILL BACKUP`. */

use crate::ast_backup::{
    BackupDestination, BackupStatement, BackupTarget, RestoreStatement, RestoreTarget,
};
use crate::ast_expr::Expr;
use crate::format::{Layout, Writer, quote_identifier, quote_string};

/**
 * Format a [`BackupStatement`] into canonical SQL text.
 *
 * Inline credentials are preserved so cluster shard dispatch can round-trip the AST;
 * callers logging or displaying SQL to users must pass the result through
 * [`crate::redact_sql_secrets`] or use [`BackupDestination::display_redacted`].
 */
pub fn format_backup(stmt: &BackupStatement, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.backup_stmt(stmt);
    w.finish()
}

/**
 * Format a [`RestoreStatement`] into canonical SQL text.
 *
 * Inline credentials are preserved for AST round-tripping; callers logging or displaying
 * SQL to users must pass the result through [`crate::redact_sql_secrets`].
 */
pub fn format_restore(stmt: &RestoreStatement, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.restore_stmt(stmt);
    w.finish()
}

/** Format a [`BackupDestination`] into canonical SQL text (preserving inline credentials). */
pub fn format_backup_destination(dest: &BackupDestination) -> String {
    let mut w = Writer::new(Layout::OneLine);
    w.backup_destination(dest);
    w.finish()
}

impl Writer {
    pub(super) fn backup_stmt(&mut self, stmt: &BackupStatement) {
        self.push("BACKUP ");
        match &stmt.target {
            BackupTarget::Table { name, partition } => {
                self.push("TABLE ");
                self.qualified(name.schema.as_deref(), &name.name);
                if let Some(target) = partition {
                    self.push(" PARTITION ");
                    self.partition_target(target);
                }
            }
            BackupTarget::Database { name } => {
                self.push("DATABASE ");
                self.push(&quote_identifier(name));
            }
            BackupTarget::All => {
                self.push("ALL");
            }
        }
        self.clause_break();
        self.push("TO ");
        self.backup_destination(&stmt.destination);
        if !stmt.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&stmt.settings);
        }
    }

    pub(super) fn restore_stmt(&mut self, stmt: &RestoreStatement) {
        self.push("RESTORE ");
        match &stmt.target {
            RestoreTarget::Table {
                name,
                target,
                partition,
            } => {
                self.push("TABLE ");
                self.qualified(name.schema.as_deref(), &name.name);
                if let Some(alias) = target {
                    self.push(" AS ");
                    self.qualified(alias.schema.as_deref(), &alias.name);
                }
                if let Some(part) = partition {
                    self.push(" PARTITION ");
                    self.partition_target(part);
                }
            }
            RestoreTarget::Database { name, target } => {
                self.push("DATABASE ");
                self.push(&quote_identifier(name));
                if let Some(alias) = target {
                    self.push(" AS ");
                    self.push(&quote_identifier(alias));
                }
            }
            RestoreTarget::All => {
                self.push("ALL");
            }
        }
        self.clause_break();
        self.push("FROM ");
        self.backup_destination(&stmt.destination);
        if !stmt.settings.is_empty() {
            self.clause_break();
            self.push("SETTINGS ");
            self.settings(&stmt.settings);
        }
    }

    pub(super) fn kill_backup_stmt(&mut self, id: &Expr) {
        self.push("KILL BACKUP ");
        self.expr(id, false);
    }

    pub(super) fn backup_destination(&mut self, dest: &BackupDestination) {
        match dest {
            BackupDestination::File { path } => {
                self.push("File(");
                self.push(&quote_string(path.as_bytes()));
                self.push(")");
            }
            BackupDestination::Disk { disk, subpath } => {
                self.push("Disk(");
                self.push(&quote_string(disk.as_bytes()));
                self.push(", ");
                self.push(&quote_string(subpath.as_bytes()));
                self.push(")");
            }
            BackupDestination::S3Named { connection, prefix } => {
                self.push("S3(");
                self.push(&quote_string(connection.as_bytes()));
                self.push(", ");
                self.push(&quote_string(prefix.as_bytes()));
                self.push(")");
            }
            BackupDestination::S3Inline {
                url,
                access_key,
                secret_key,
                session_token,
            } => {
                self.push("S3(");
                self.push(&quote_string(url.as_bytes()));
                if let (Some(ak), Some(sk)) = (access_key, secret_key) {
                    self.push(", ");
                    self.push(&quote_string(ak.as_bytes()));
                    self.push(", ");
                    self.push(&quote_string(sk.as_bytes()));
                    if let Some(tok) = session_token {
                        self.push(", ");
                        self.push(&quote_string(tok.as_bytes()));
                    }
                }
                self.push(")");
            }
            BackupDestination::R2Named { connection, prefix } => {
                self.push("R2(");
                self.push(&quote_string(connection.as_bytes()));
                self.push(", ");
                self.push(&quote_string(prefix.as_bytes()));
                self.push(")");
            }
            BackupDestination::R2Inline {
                url,
                access_key,
                secret_key,
                session_token,
            } => {
                self.push("R2(");
                self.push(&quote_string(url.as_bytes()));
                if let (Some(ak), Some(sk)) = (access_key, secret_key) {
                    self.push(", ");
                    self.push(&quote_string(ak.as_bytes()));
                    self.push(", ");
                    self.push(&quote_string(sk.as_bytes()));
                    if let Some(tok) = session_token {
                        self.push(", ");
                        self.push(&quote_string(tok.as_bytes()));
                    }
                }
                self.push(")");
            }
        }
    }
}
