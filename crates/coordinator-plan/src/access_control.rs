/*! Per-user statement and object authorization shared by every resolution path. */

use coordinator_types::{Error, ErrorCode, Result};

pub use coordinator_types::{
    ActiveRoleSet, GrantObjectKind, Privilege, RowPolicyDecision, RowPolicyOp, RowPolicyPhase,
};

/** A user's configured rights to read, modify, and administer named objects. */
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

    /** Check `SELECT` on a table or view under the session's active role set. */
    fn table_allowed_with_roles(
        &self,
        user: &str,
        _roles: &ActiveRoleSet,
        database: &str,
        object: &str,
    ) -> bool {
        self.table_allowed(user, database, object)
    }

    /** Check `SELECT` on a dictionary under the session's active role set. */
    fn dictionary_allowed_with_roles(
        &self,
        user: &str,
        _roles: &ActiveRoleSet,
        database: &str,
        object: &str,
    ) -> bool {
        self.dictionary_allowed(user, database, object)
    }

    /** Check a statement privilege on a table/global target under the session's active role set. */
    fn statement_allowed_with_roles(
        &self,
        user: &str,
        _roles: &ActiveRoleSet,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.statement_allowed(user, privilege, database, object)
    }

    /** Check a statement privilege on a dictionary target under the session's active role set. */
    fn dictionary_privilege_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        if privilege == Privilege::Select {
            self.dictionary_allowed_with_roles(user, roles, database, object)
        } else {
            self.statement_allowed_with_roles(user, roles, privilege, database, object)
        }
    }

    /** Check a statement privilege on a stored procedure target under the session's active role set. */
    fn procedure_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.statement_allowed_with_roles(user, roles, privilege, database, object)
    }

    /** Whether `user` holds global `ACCESS` privilege (or admin/unrestricted status) under `roles`. */
    fn access_allowed(&self, user: &str, roles: &ActiveRoleSet) -> bool {
        self.is_unrestricted()
            || self.statement_allowed_with_roles(user, roles, Privilege::Access, "*", "*")
    }

    /**
     * Whether `user` holds `WITH GRANT OPTION` for `(privilege, kind, database, object)`
     * under `roles` (or holds `ACCESS` / unrestricted status).
     */
    fn grant_option_allowed(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        _privilege: Privilege,
        _kind: GrantObjectKind,
        _database: Option<&str>,
        _object: Option<&str>,
    ) -> bool {
        self.access_allowed(user, roles)
    }

    /**
     * Whether `user` holds `WITH ADMIN OPTION` for `role` under `roles` (or holds
     * `ACCESS` / unrestricted status).
     */
    fn role_admin_option_allowed(&self, user: &str, roles: &ActiveRoleSet, _role: &str) -> bool {
        self.access_allowed(user, roles)
    }

    /**
     * Verify that `user`'s account is still active (exists, enabled, and not expired).
     *
     * # Errors
     *
     * Implementations return `ACCOUNT_DISABLED` when disabled or expired, or
     * `AUTHENTICATION_FAILED` when an open session's user was dropped.
     */
    fn check_account_active(&self, _user: &str) -> Result<()> {
        Ok(())
    }

    /**
     * Evaluate active `ROW POLICY` rules on `(database, table)` for `(user, roles, op, phase)`.
     *
     * Defaults to [`RowPolicyDecision::Bypass`] so embedded and mock policies remain
     * unaffected unless they implement row-level security.
     */
    fn row_policy_decision(
        &self,
        _user: &str,
        _roles: &ActiveRoleSet,
        _database: &str,
        _table: &str,
        _op: RowPolicyOp,
        _phase: RowPolicyPhase,
    ) -> RowPolicyDecision {
        RowPolicyDecision::Bypass
    }

    /**
     * Whether row-level security is active on `(database, table)` for `(user, roles)`.
     *
     * Used by the engine to route `UPDATE`/`DELETE`/`INSERT` away from lightweight/async
     * fast paths whenever policies must be enforced.
     */
    fn has_row_policies_for_user(
        &self,
        _user: &str,
        _roles: &ActiveRoleSet,
        _database: &str,
        _table: &str,
    ) -> bool {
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

impl SelectAccess for coordinator_catalog::access::AccessStore {
    fn table_allowed(&self, user: &str, database: &str, object: &str) -> bool {
        self.table_allowed_with_roles(user, &ActiveRoleSet::All, database, object)
    }

    fn dictionary_allowed(&self, user: &str, database: &str, object: &str) -> bool {
        self.dictionary_allowed_with_roles(user, &ActiveRoleSet::All, database, object)
    }

    fn statement_allowed(
        &self,
        user: &str,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.statement_allowed_with_roles(user, &ActiveRoleSet::All, privilege, database, object)
    }

    fn is_unrestricted(&self) -> bool {
        self.is_anonymous_mode()
    }

    fn table_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        database: &str,
        object: &str,
    ) -> bool {
        self.snapshot().allows_table_select(
            user,
            roles,
            database,
            object,
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn dictionary_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        database: &str,
        object: &str,
    ) -> bool {
        self.dictionary_privilege_allowed_with_roles(
            user,
            roles,
            Privilege::Select,
            database,
            object,
        )
    }

    fn dictionary_privilege_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.snapshot().allows(
            user,
            roles,
            privilege,
            GrantObjectKind::Dictionary,
            database,
            object,
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn statement_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.snapshot().allows(
            user,
            roles,
            privilege,
            GrantObjectKind::Table,
            database,
            object,
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn procedure_allowed_with_roles(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.snapshot().allows(
            user,
            roles,
            privilege,
            GrantObjectKind::Procedure,
            database,
            object,
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn access_allowed(&self, user: &str, roles: &ActiveRoleSet) -> bool {
        self.snapshot().allows(
            user,
            roles,
            Privilege::Access,
            GrantObjectKind::Table,
            "*",
            "*",
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn grant_option_allowed(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        privilege: Privilege,
        kind: GrantObjectKind,
        database: Option<&str>,
        object: Option<&str>,
    ) -> bool {
        let target = coordinator_catalog::access::GrantTarget {
            object_kind: kind,
            database: database.map(str::to_owned),
            object: object.map(str::to_owned),
        };
        self.snapshot().has_grant_option(
            user,
            roles,
            privilege,
            &target,
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn role_admin_option_allowed(&self, user: &str, roles: &ActiveRoleSet, role: &str) -> bool {
        self.snapshot().has_admin_option(
            user,
            roles,
            role,
            coordinator_catalog::access::now_utc_ms(),
        )
    }

    fn check_account_active(&self, user: &str) -> Result<()> {
        coordinator_catalog::access::AccessStore::check_account_active(self, user)
    }

    fn row_policy_decision(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        database: &str,
        table: &str,
        op: RowPolicyOp,
        phase: RowPolicyPhase,
    ) -> RowPolicyDecision {
        coordinator_catalog::access::AccessStore::row_policy_decision(
            self, user, roles, database, table, op, phase,
        )
    }

    fn has_row_policies_for_user(
        &self,
        user: &str,
        roles: &ActiveRoleSet,
        database: &str,
        table: &str,
    ) -> bool {
        coordinator_catalog::access::AccessStore::has_row_policies(
            self, user, roles, database, table,
        )
    }
}

static ALL_ROLES: ActiveRoleSet = ActiveRoleSet::All;

/** The authenticated identity, active role set, and authorization policy of one statement. */
#[derive(Clone, Copy)]
pub struct StatementAccess<'a> {
    pub user: &'a str,
    pub active_roles: &'a ActiveRoleSet,
    pub policy: &'a dyn SelectAccess,
}

impl<'a> StatementAccess<'a> {
    /** Construct an unrestricted statement access context for embedded/internal statements. */
    pub fn allow_all() -> Self {
        static ALLOW: AllowAll = AllowAll;
        Self {
            user: "default",
            active_roles: &ALL_ROLES,
            policy: &ALLOW,
        }
    }

    /** Construct a statement access context for `user` with all granted roles active. */
    pub fn new(user: &'a str, policy: &'a dyn SelectAccess) -> Self {
        Self {
            user,
            active_roles: &ALL_ROLES,
            policy,
        }
    }

    /** Construct a statement access context with an explicit session [`ActiveRoleSet`]. */
    pub fn with_roles(
        user: &'a str,
        active_roles: &'a ActiveRoleSet,
        policy: &'a dyn SelectAccess,
    ) -> Self {
        Self {
            user,
            active_roles,
            policy,
        }
    }

    /** Verify the session user's account is still enabled and unexpired. */
    pub fn check_account_active(self) -> Result<()> {
        self.policy.check_account_active(self.user)
    }

    /** Check `SELECT` permission on a table or view. */
    pub fn check_table(self, database: &str, object: &str) -> Result<()> {
        if self
            .policy
            .table_allowed_with_roles(self.user, self.active_roles, database, object)
        {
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

    /** Check `SELECT` permission on a dictionary. */
    pub fn check_dictionary(self, database: &str, object: &str) -> Result<()> {
        self.check_dictionary_privilege(Privilege::Select, database, object)
    }

    /** Check a dictionary privilege (`SELECT`, `CREATE`, or `DROP`). */
    pub fn check_dictionary_privilege(
        self,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> Result<()> {
        if self.policy.dictionary_privilege_allowed_with_roles(
            self.user,
            self.active_roles,
            privilege,
            database,
            object,
        ) {
            return Ok(());
        }
        Err(access_denied(
            self.user,
            privilege,
            "dictionary",
            database,
            object,
        ))
    }

    /** Check a table- or server-scoped statement privilege. */
    pub fn check_statement(self, privilege: Privilege, database: &str, object: &str) -> Result<()> {
        if self.policy.statement_allowed_with_roles(
            self.user,
            self.active_roles,
            privilege,
            database,
            object,
        ) {
            return Ok(());
        }
        Err(access_denied(
            self.user, privilege, "object", database, object,
        ))
    }

    /** Check a stored-procedure privilege (`EXECUTE`, `CREATE`, or `DROP`). */
    pub fn check_procedure(self, privilege: Privilege, database: &str, object: &str) -> Result<()> {
        if self.policy.procedure_allowed_with_roles(
            self.user,
            self.active_roles,
            privilege,
            database,
            object,
        ) {
            return Ok(());
        }
        Err(access_denied(
            self.user,
            privilege,
            "procedure",
            database,
            object,
        ))
    }

    /** Check global `ACCESS` privilege required for RBAC user/role administration. */
    pub fn check_access(self) -> Result<()> {
        if self.policy.access_allowed(self.user, self.active_roles) {
            return Ok(());
        }
        Err(access_denied(
            self.user,
            Privilege::Access,
            "object",
            "*",
            "*",
        ))
    }

    /** Evaluate active `ROW POLICY` rules on `(database, table)` for `(op, phase)`. */
    pub fn row_policy_decision(
        self,
        database: &str,
        table: &str,
        op: RowPolicyOp,
        phase: RowPolicyPhase,
    ) -> RowPolicyDecision {
        self.policy
            .row_policy_decision(self.user, self.active_roles, database, table, op, phase)
    }

    /** Return whether row-level security is active on `(database, table)` for this statement. */
    pub fn has_row_policies(self, database: &str, table: &str) -> bool {
        self.policy
            .has_row_policies_for_user(self.user, self.active_roles, database, table)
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
