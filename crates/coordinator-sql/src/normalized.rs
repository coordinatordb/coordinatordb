/*! Query classification and normalized-query hashing. */

use crate::{Statement, TokenKind, tokenize};
use coordinator_types::Result;
use siphasher::sip::SipHasher24;
use std::hash::Hasher;

/** SipHash-2-4 with both keys set to zero. */
pub fn sip_hash64(bytes: &[u8]) -> u64 {
    SipHasher24::new_with_keys(0, 0).hash(bytes)
}

/**
 * Hash significant SQL tokens while replacing literals and complex aliases with placeholders.
 * Comma-separated literal lists are coalesced before hashing.
 *
 * # Errors
 *
 * Returns the SQL lexer's first lexical error.
 */
pub fn normalized_query_hash(sql: &str) -> Result<u64> {
    normalized_query_hash_with_names(sql, false)
}

/** The same hash with an explicit choice to preserve every identifier name. */
pub fn normalized_query_hash_with_names(sql: &str, keep_names: bool) -> Result<u64> {
    let tokens = tokenize(sql)?;
    let mut hash = SipHasher24::new_with_keys(0, 0);
    let mut literal_count = 0usize;
    let mut previous_comma = false;
    for token in tokens {
        if matches!(
            token.kind,
            TokenKind::Number(_) | TokenKind::Str(_) | TokenKind::Blob(_) | TokenKind::Param(_)
        ) {
            if literal_count == 0 {
                hash.write(&[0]);
            }
            literal_count += 1;
            previous_comma = false;
            continue;
        }
        if matches!(token.kind, TokenKind::Comma) && literal_count != 0 {
            previous_comma = true;
            continue;
        }
        if literal_count > 1 {
            hash.write(&[0]);
        }
        if previous_comma {
            hash.write(b",");
        }
        literal_count = 0;
        previous_comma = false;
        if matches!(token.kind, TokenKind::Eof) {
            break;
        }

        let identifier = matches!(
            token.kind,
            TokenKind::Ident | TokenKind::QuotedIdent { .. } | TokenKind::Keyword(_)
        ) && (matches!(token.kind, TokenKind::QuotedIdent { .. })
            || sql.as_bytes().get(token.end) != Some(&b'('));
        if identifier {
            let text = token.text(sql).as_bytes();
            if keep_names {
                hash.write(text);
            } else if complex_identifier(text) {
                hash.write(&[1]);
            } else {
                hash.write(text);
            }
        } else {
            hash.write(token.text(sql).as_bytes());
        }
    }
    Ok(hash.finish())
}

fn complex_identifier(text: &[u8]) -> bool {
    if text.len() >= 36 {
        return true;
    }
    let mut digits = 0;
    text.iter().any(|byte| {
        if byte.is_ascii_whitespace() {
            return true;
        }
        if byte.is_ascii_digit() {
            digits += 1;
        }
        digits > 2
    })
}

/** Broad query-kind name for this statement. */
pub fn query_kind(statement: &Statement) -> &'static str {
    match statement {
        Statement::Select(_) => "Select",
        Statement::Insert(_) => "Insert",
        Statement::Truncate { .. } => "Truncate",
        Statement::Update(_) => "Update",
        Statement::Delete(_) => "Delete",
        Statement::Merge(_) => "Merge",
        Statement::CreateDatabase(_)
        | Statement::CreateTable(_)
        | Statement::CreateIndex(_)
        | Statement::CreateView(_)
        | Statement::CreateMaterializedView(_)
        | Statement::CreateDictionary(_)
        | Statement::CreateFunction(_)
        | Statement::CreateSequence(_)
        | Statement::CreateTrigger(_)
        | Statement::CreateProcedure(_)
        | Statement::CreateUser(_)
        | Statement::CreateRole(_)
        | Statement::CreateRowPolicy(_)
        | Statement::CreateSettingsProfile(_)
        | Statement::CreateQuota(_) => "Create",
        Statement::Call(_) => "Call",
        Statement::Do(_) => "Do",
        Statement::RefreshMaterializedView(_) => "Refresh",
        Statement::DropDatabase(_)
        | Statement::Drop(_)
        | Statement::DropUser(_)
        | Statement::DropRole(_)
        | Statement::DropRowPolicy(_)
        | Statement::DropSettingsProfile(_)
        | Statement::DropQuota(_) => "Drop",
        Statement::RenameTable { .. } => "Rename",
        Statement::AlterTable(_)
        | Statement::AlterSequence(_)
        | Statement::AlterUser(_)
        | Statement::AlterRole(_)
        | Statement::AlterRowPolicy(_)
        | Statement::AlterSettingsProfile(_)
        | Statement::AlterQuota(_) => "Alter",
        Statement::Grant(_) => "Grant",
        Statement::Revoke(_) => "Revoke",
        Statement::Optimize { .. } => "Optimize",
        Statement::System { .. } => "System",
        Statement::Set(_) | Statement::SetRole(_) => "Set",
        Statement::UseDatabase(_) => "Use",
        Statement::ShowTables(_)
        | Statement::ShowDatabases(_)
        | Statement::ShowCreate(_)
        | Statement::ShowUsers
        | Statement::ShowRoles
        | Statement::ShowGrants { .. }
        | Statement::ShowRowPolicies { .. }
        | Statement::ShowCreateRowPolicy { .. }
        | Statement::ShowSettingsProfiles
        | Statement::ShowCreateSettingsProfile { .. }
        | Statement::ShowQuotas
        | Statement::ShowCreateQuota { .. }
        | Statement::ShowQuotaCurrent => "Show",
        Statement::Describe(_) => "Describe",
        Statement::Exists(_) => "Exists",
        Statement::Explain { .. } => "Explain",
        Statement::KillMutation { .. } | Statement::KillBackup { .. } => "KillQuery",
        Statement::Backup(_) => "Backup",
        Statement::Restore(_) => "Restore",
        Statement::Begin { .. } => "Begin",
        Statement::Commit => "Commit",
        Statement::Rollback => "Rollback",
        Statement::Savepoint(_) => "Savepoint",
        Statement::RollbackToSavepoint(_) => "RollbackToSavepoint",
        Statement::ReleaseSavepoint(_) => "ReleaseSavepoint",
        Statement::SetTransaction { .. } => "SetTransaction",
        Statement::Prepare { .. } => "Prepare",
        Statement::Execute { .. } => "Execute",
        Statement::Deallocate { .. } => "Deallocate",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_and_literal_lists_normalize_like_reference() {
        for (left, right) in [
            ("SELECT 1", "SELECT 999"),
            ("SELECT 'a'", "SELECT 'longer'"),
            (
                "SELECT * FROM t WHERE x IN (1, 2, 3)",
                "SELECT * FROM t WHERE x IN (9, 8)",
            ),
            ("SELECT 1 /* comment */ + 2", "SELECT 100 + 200"),
        ] {
            assert_eq!(
                normalized_query_hash(left).unwrap(),
                normalized_query_hash(right).unwrap(),
                "{left} / {right}"
            );
        }
        assert_ne!(
            normalized_query_hash("SELECT 1").unwrap(),
            normalized_query_hash("SELECT 1, 2").unwrap()
        );
        assert_ne!(
            normalized_query_hash("SELECT a + 1").unwrap(),
            normalized_query_hash("SELECT a * 1").unwrap()
        );
    }

    #[test]
    fn identifiers_follow_the_complexity_rule() {
        assert_eq!(
            normalized_query_hash("SELECT abc123 AS a123").unwrap(),
            normalized_query_hash("SELECT abc123 AS z999").unwrap()
        );
        assert_ne!(
            normalized_query_hash("SELECT abc12 AS alias").unwrap(),
            normalized_query_hash("SELECT abc123 AS alias").unwrap()
        );
        assert_ne!(
            normalized_query_hash_with_names("SELECT 1 AS abc123", true).unwrap(),
            normalized_query_hash_with_names("SELECT 1 AS another", true).unwrap()
        );
    }

    #[test]
    fn every_statement_has_reference_query_kind() {
        for (sql, kind) in [
            ("SELECT 1", "Select"),
            ("INSERT INTO t VALUES (1)", "Insert"),
            ("DELETE FROM t WHERE 1", "Delete"),
            ("CREATE DATABASE d", "Create"),
            ("CREATE TABLE t(x Int64)", "Create"),
            ("CREATE INDEX i ON t(x) TYPE minmax", "Create"),
            ("CREATE VIEW v AS SELECT 1", "Create"),
            ("DROP DATABASE d", "Drop"),
            ("DROP TABLE t", "Drop"),
            ("RENAME TABLE t TO u", "Rename"),
            ("ALTER TABLE t ADD COLUMN x Int64", "Alter"),
            ("ALTER SEQUENCE s RESTART WITH 1", "Alter"),
            ("OPTIMIZE TABLE t", "Optimize"),
            ("SYSTEM STOP MERGES t", "System"),
            ("SET max_workers = 2", "Set"),
            ("USE default", "Use"),
            ("SHOW TABLES", "Show"),
            ("SHOW DATABASES", "Show"),
            ("SHOW CREATE TABLE t", "Show"),
            ("DESCRIBE t", "Describe"),
            ("EXISTS TABLE t", "Exists"),
            ("EXPLAIN SELECT 1", "Explain"),
            ("EXPLAIN ANALYZE SELECT 1", "Explain"),
            (
                "EXPLAIN (ANALYZE, FORMAT JSON, BUFFERS) SELECT 1",
                "Explain",
            ),
            ("KILL MUTATION WHERE mutation_id = 'x'", "KillQuery"),
            ("KILL BACKUP 'job-1'", "KillQuery"),
            ("BACKUP ALL TO File('/tmp/b1')", "Backup"),
            ("RESTORE ALL FROM File('/tmp/b1')", "Restore"),
            ("BEGIN", "Begin"),
            ("BEGIN TRANSACTION", "Begin"),
            ("BEGIN READ ONLY", "Begin"),
            ("COMMIT", "Commit"),
            ("ROLLBACK", "Rollback"),
            ("SAVEPOINT sp1", "Savepoint"),
            ("ROLLBACK TO SAVEPOINT sp1", "RollbackToSavepoint"),
            ("RELEASE SAVEPOINT sp1", "ReleaseSavepoint"),
            ("SET TRANSACTION READ ONLY", "SetTransaction"),
            ("PREPARE q AS SELECT 1", "Prepare"),
            ("EXECUTE q(1)", "Execute"),
            ("DEALLOCATE q", "Deallocate"),
            ("DEALLOCATE ALL", "Deallocate"),
            ("CREATE USER alice WITH PASSWORD 'pw'", "Create"),
            ("ALTER USER alice ENABLE", "Alter"),
            ("DROP USER alice", "Drop"),
            ("CREATE ROLE analyst", "Create"),
            ("ALTER ROLE analyst RENAME TO analyst2", "Alter"),
            ("DROP ROLE analyst2", "Drop"),
            ("GRANT SELECT ON *.* TO analyst", "Grant"),
            ("REVOKE SELECT ON *.* FROM analyst", "Revoke"),
            ("SET ROLE ALL", "Set"),
            ("SHOW USERS", "Show"),
            ("SHOW ROLES", "Show"),
            ("SHOW GRANTS", "Show"),
            ("CREATE ROW POLICY p ON t USING (a = 1)", "Create"),
            ("ALTER ROW POLICY p ON t USING (a = 2)", "Alter"),
            ("DROP ROW POLICY p ON t", "Drop"),
            ("SHOW ROW POLICIES", "Show"),
            ("SHOW CREATE ROW POLICY p ON t", "Show"),
            (
                "CREATE SETTINGS PROFILE sp SETTINGS max_workers = 2",
                "Create",
            ),
            ("ALTER SETTINGS PROFILE sp TO NONE", "Alter"),
            ("DROP SETTINGS PROFILE sp", "Drop"),
            ("SHOW SETTINGS PROFILES", "Show"),
            ("SHOW CREATE SETTINGS PROFILE sp", "Show"),
            (
                "CREATE QUOTA q FOR INTERVAL 1 HOUR MAX queries = 10",
                "Create",
            ),
            ("ALTER QUOTA q TO NONE", "Alter"),
            ("DROP QUOTA q", "Drop"),
            ("SHOW QUOTAS", "Show"),
            ("SHOW CREATE QUOTA q", "Show"),
            ("SHOW QUOTA CURRENT", "Show"),
        ] {
            let ast = crate::parse(sql).unwrap();
            assert_eq!(query_kind(&ast.statements[0]), kind, "{sql}");
        }
    }
}
