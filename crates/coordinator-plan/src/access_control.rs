/*! Per-user statement and object authorization shared by every resolution path. */

use coordinator_types::{Error, ErrorCode, Result};

/** A statement-level right over one database object. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Privilege {
    Select,
    Insert,
    Update,
    Delete,
    Create,
    Drop,
    Change,
    Optimize,
    System,
    Execute,
    Backup,
    Restore,
}

impl Privilege {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
            Self::Create => "CREATE",
            Self::Drop => "DROP",
            Self::Change => "CHANGE",
            Self::Optimize => "OPTIMIZE",
            Self::System => "SYSTEM",
            Self::Execute => "EXECUTE",
            Self::Backup => "BACKUP",
            Self::Restore => "RESTORE",
        }
    }
}

/** A user's configured rights to read and change named objects. */
pub trait SelectAccess: Send + Sync {
    fn table_allowed(&self, user: &str, database: &str, object: &str) -> bool;
    fn dictionary_allowed(&self, user: &str, database: &str, object: &str) -> bool;

    /** Existing policies remain read-only filters; full access policies may restrict writes too. */
    fn statement_allowed(
        &self,
        _user: &str,
        _privilege: Privilege,
        _database: &str,
        _object: &str,
    ) -> bool {
        true
    }
    /** Whether this policy grants unrestricted access to all objects (e.g. [`AllowAll`]). */
    fn is_unrestricted(&self) -> bool {
        false
    }
}

/** The policy for embedded and unauthenticated connections. */
#[derive(Debug, Default)]
pub struct AllowAll;

impl SelectAccess for AllowAll {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn is_unrestricted(&self) -> bool {
        true
    }
}

/** The authenticated identity and authorization policy of one statement. */
#[derive(Clone, Copy)]
pub struct StatementAccess<'a> {
    pub user: &'a str,
    pub policy: &'a dyn SelectAccess,
}

impl<'a> StatementAccess<'a> {
    pub fn allow_all() -> Self {
        static ALLOW: AllowAll = AllowAll;
        Self {
            user: "default",
            policy: &ALLOW,
        }
    }

    pub fn check_table(self, database: &str, object: &str) -> Result<()> {
        if self.policy.table_allowed(self.user, database, object) {
            return Ok(());
        }
        Err(access_denied(
            self.user,
            Privilege::Select,
            "table",
            database,
            object,
        ))
    }

    pub fn check_dictionary(self, database: &str, object: &str) -> Result<()> {
        if self.policy.dictionary_allowed(self.user, database, object) {
            return Ok(());
        }
        Err(access_denied(
            self.user,
            Privilege::Select,
            "dictionary",
            database,
            object,
        ))
    }

    pub fn check_statement(self, privilege: Privilege, database: &str, object: &str) -> Result<()> {
        if self
            .policy
            .statement_allowed(self.user, privilege, database, object)
        {
            return Ok(());
        }
        Err(access_denied(
            self.user, privilege, "object", database, object,
        ))
    }
}

fn access_denied(
    user: &str,
    privilege: Privilege,
    kind: &str,
    database: &str,
    object: &str,
) -> Error {
    Error::new(
        ErrorCode::AccessDenied,
        format!(
            "User {user} has no {} right on {kind} {database}.{object}",
            privilege.as_str()
        ),
    )
}
