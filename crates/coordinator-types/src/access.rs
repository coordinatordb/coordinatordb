/*!
 * Shared SQL RBAC vocabulary: [`Privilege`], [`GrantObjectKind`], and [`ActiveRoleSet`].
 *
 * Kept in the leaf `coordinator-types` crate so the SQL parser, catalog access store,
 * planner, engine, and metastore share one canonical representation without dependency cycles.
 */

use std::fmt;

/**
 * A privilege grantable on database objects or globally across the server (`*.*`).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{GrantObjectKind, Privilege};
 *
 * assert_eq!(Privilege::Alter.as_str(), "ALTER");
 * assert_eq!(Privilege::from_name("access"), Some(Privilege::Access));
 * assert!(Privilege::Access.is_valid_for_target(GrantObjectKind::Table, true));
 * assert!(!Privilege::Access.is_valid_for_target(GrantObjectKind::Table, false));
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Privilege {
    /** Read rows from tables, views, or dictionaries. */
    Select,
    /** Insert rows into tables. */
    Insert,
    /** Update existing rows in tables. */
    Update,
    /** Delete or truncate rows in tables. */
    Delete,
    /** Create databases, tables, views, dictionaries, functions, sequences, triggers, or procedures. */
    Create,
    /** Drop databases, tables, views, dictionaries, functions, sequences, triggers, or procedures. */
    Drop,
    /** Alter tables, rename tables, or alter sequences. */
    Alter,
    /** Run `OPTIMIZE TABLE` maintenance. */
    Optimize,
    /** Execute stored procedures (`CALL`) or `DO` blocks. */
    Execute,
    /** Run online `BACKUP` operations. */
    Backup,
    /** Run online `RESTORE` operations. */
    Restore,
    /** Run server-wide `SYSTEM`, external table functions, and full system-table inspection. */
    System,
    /** Manage users, roles, and privilege/role grants (`CREATE/ALTER/DROP USER/ROLE`, `GRANT`, `REVOKE`). */
    Access,
}

impl Privilege {
    /** All 13 privileges, expanded by `GRANT ALL [PRIVILEGES] ON *.*`. */
    pub const ALL: &'static [Privilege] = &[
        Self::Select,
        Self::Insert,
        Self::Update,
        Self::Delete,
        Self::Create,
        Self::Drop,
        Self::Alter,
        Self::Optimize,
        Self::Execute,
        Self::Backup,
        Self::Restore,
        Self::System,
        Self::Access,
    ];

    /** The 11 object-level privileges valid on `[TABLE] db.*` and `[TABLE] db.table`. */
    pub const TABLE_OBJECT_ALL: &'static [Privilege] = &[
        Self::Select,
        Self::Insert,
        Self::Update,
        Self::Delete,
        Self::Create,
        Self::Drop,
        Self::Alter,
        Self::Optimize,
        Self::Execute,
        Self::Backup,
        Self::Restore,
    ];

    /** The 3 privileges valid on `DICTIONARY` targets. */
    pub const DICTIONARY_ALL: &'static [Privilege] = &[Self::Select, Self::Create, Self::Drop];

    /** The 3 privileges valid on `PROCEDURE` targets. */
    pub const PROCEDURE_ALL: &'static [Privilege] = &[Self::Execute, Self::Create, Self::Drop];

    /** Canonical uppercase SQL spelling of this privilege. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
            Self::Create => "CREATE",
            Self::Drop => "DROP",
            Self::Alter => "ALTER",
            Self::Optimize => "OPTIMIZE",
            Self::Execute => "EXECUTE",
            Self::Backup => "BACKUP",
            Self::Restore => "RESTORE",
            Self::System => "SYSTEM",
            Self::Access => "ACCESS",
        }
    }

    /**
     * Parse a privilege name case-insensitively.
     *
     * # Returns
     *
     * `Some(privilege)` for one of the 13 canonical privilege names, or `None` otherwise.
     */
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("select") {
            Some(Self::Select)
        } else if name.eq_ignore_ascii_case("insert") {
            Some(Self::Insert)
        } else if name.eq_ignore_ascii_case("update") {
            Some(Self::Update)
        } else if name.eq_ignore_ascii_case("delete") {
            Some(Self::Delete)
        } else if name.eq_ignore_ascii_case("create") {
            Some(Self::Create)
        } else if name.eq_ignore_ascii_case("drop") {
            Some(Self::Drop)
        } else if name.eq_ignore_ascii_case("alter") {
            Some(Self::Alter)
        } else if name.eq_ignore_ascii_case("optimize") {
            Some(Self::Optimize)
        } else if name.eq_ignore_ascii_case("execute") {
            Some(Self::Execute)
        } else if name.eq_ignore_ascii_case("backup") {
            Some(Self::Backup)
        } else if name.eq_ignore_ascii_case("restore") {
            Some(Self::Restore)
        } else if name.eq_ignore_ascii_case("system") {
            Some(Self::System)
        } else if name.eq_ignore_ascii_case("access") {
            Some(Self::Access)
        } else {
            None
        }
    }

    /** Whether this privilege is strictly server-global (valid only on `[TABLE] *.*`). */
    pub const fn is_global_only(self) -> bool {
        matches!(self, Self::System | Self::Access)
    }

    /**
     * Whether `self` is compatible with a grant target of `kind`.
     *
     * `is_global_wildcard` is `true` when both database and object are `*` (`*.*`).
     */
    pub const fn is_valid_for_target(
        self,
        kind: GrantObjectKind,
        is_global_wildcard: bool,
    ) -> bool {
        match kind {
            GrantObjectKind::Table => {
                if is_global_wildcard {
                    true
                } else {
                    !self.is_global_only()
                }
            }
            GrantObjectKind::Dictionary => {
                matches!(self, Self::Select | Self::Create | Self::Drop)
            }
            GrantObjectKind::Procedure => {
                matches!(self, Self::Execute | Self::Create | Self::Drop)
            }
        }
    }
}

impl fmt::Display for Privilege {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/**
 * The namespace of database object addressed by an RBAC privilege grant.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{GrantObjectKind, Privilege};
 *
 * assert_eq!(GrantObjectKind::Dictionary.as_str(), "DICTIONARY");
 * assert_eq!(
 *     GrantObjectKind::Procedure.all_privileges(false),
 *     &[Privilege::Execute, Privilege::Create, Privilege::Drop]
 * );
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantObjectKind {
    /** Tables, views, materialized views, sequences, functions, triggers, and global `*.*` scope. */
    Table,
    /** External/internal dictionaries (`ON DICTIONARY ...`). */
    Dictionary,
    /** Stored procedures (`ON PROCEDURE ...`). */
    Procedure,
}

impl GrantObjectKind {
    /** Canonical uppercase SQL spelling (`"TABLE"`, `"DICTIONARY"`, or `"PROCEDURE"`). */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Table => "TABLE",
            Self::Dictionary => "DICTIONARY",
            Self::Procedure => "PROCEDURE",
        }
    }

    /** Parse an object kind name case-insensitively. */
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("table") {
            Some(Self::Table)
        } else if name.eq_ignore_ascii_case("dictionary") {
            Some(Self::Dictionary)
        } else if name.eq_ignore_ascii_case("procedure") {
            Some(Self::Procedure)
        } else {
            None
        }
    }

    /**
     * Expand `ALL [PRIVILEGES]` for this object kind.
     *
     * `is_global_wildcard` is `true` only for `*.*` (both database and object are wildcards).
     */
    pub const fn all_privileges(self, is_global_wildcard: bool) -> &'static [Privilege] {
        match self {
            Self::Table if is_global_wildcard => Privilege::ALL,
            Self::Table => Privilege::TABLE_OBJECT_ALL,
            Self::Dictionary => Privilege::DICTIONARY_ALL,
            Self::Procedure => Privilege::PROCEDURE_ALL,
        }
    }
}

impl fmt::Display for GrantObjectKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/**
 * Explicit session role activation state controlled by `SET ROLE`.
 *
 * New sessions start in [`ActiveRoleSet::All`], meaning all roles granted to the
 * authenticated user (directly or transitively) are active.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::ActiveRoleSet;
 *
 * assert_eq!(ActiveRoleSet::default(), ActiveRoleSet::All);
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ActiveRoleSet {
    /** Every role granted directly or transitively to the user is active (`SET ROLE ALL` / `DEFAULT`). */
    #[default]
    All,
    /** No roles are active; only direct user grants and `is_admin` apply (`SET ROLE NONE`). */
    None,
    /** Only the explicitly selected roles and their transitive descendants are active (`SET ROLE r1, r2`). */
    Named(Vec<String>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn privilege_round_trips_and_validates_targets() {
        assert_eq!(Privilege::ALL.len(), 13);
        for &priv_ in Privilege::ALL {
            assert_eq!(Privilege::from_name(priv_.as_str()), Some(priv_));
            assert_eq!(
                Privilege::from_name(&priv_.as_str().to_ascii_lowercase()),
                Some(priv_)
            );
            assert_eq!(priv_.to_string(), priv_.as_str());
            assert!(priv_.is_valid_for_target(GrantObjectKind::Table, true));
        }
        assert_eq!(Privilege::from_name("change"), None);
        assert_eq!(Privilege::from_name("unknown"), None);

        assert!(!Privilege::System.is_valid_for_target(GrantObjectKind::Table, false));
        assert!(!Privilege::Access.is_valid_for_target(GrantObjectKind::Table, false));
        assert!(Privilege::Alter.is_valid_for_target(GrantObjectKind::Table, false));

        assert!(Privilege::Select.is_valid_for_target(GrantObjectKind::Dictionary, false));
        assert!(!Privilege::Insert.is_valid_for_target(GrantObjectKind::Dictionary, false));
        assert!(Privilege::Execute.is_valid_for_target(GrantObjectKind::Procedure, false));
        assert!(!Privilege::Select.is_valid_for_target(GrantObjectKind::Procedure, false));
    }

    #[test]
    fn grant_object_kind_expands_all_privileges() {
        assert_eq!(GrantObjectKind::Table.all_privileges(true).len(), 13);
        assert_eq!(GrantObjectKind::Table.all_privileges(false).len(), 11);
        assert_eq!(GrantObjectKind::Dictionary.all_privileges(true).len(), 3);
        assert_eq!(GrantObjectKind::Procedure.all_privileges(false).len(), 3);
        for kind in [
            GrantObjectKind::Table,
            GrantObjectKind::Dictionary,
            GrantObjectKind::Procedure,
        ] {
            assert_eq!(GrantObjectKind::from_name(kind.as_str()), Some(kind));
            assert_eq!(kind.to_string(), kind.as_str());
        }
    }
}
