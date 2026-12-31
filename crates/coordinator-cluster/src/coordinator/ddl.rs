/*!
 * Cluster-wide DDL broadcast, Raft metastore DDL/RBAC execution, pre-hashed SQL RBAC
 * formatting, and lazy per-shard table schema synchronization.
 */

use super::health::offline_error;
use super::{ClusterLogLevel, NodeCoordinator, empty_query_result};
use crate::router::CacheInvalidation;
use crate::topology::{OnNodeError, RemoteMember};
use crate::transport::{LocalExecutor, is_transport_error};
use coordinator_sql::{Layout, Setting, Statement, format_create_table, parse};
use coordinator_types::{Error, ErrorCode, QueryResult};
use std::sync::{Arc, PoisonError};

impl NodeCoordinator {
    pub(super) fn run_ddl_broadcast(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        invalidate: CacheInvalidation,
        created_table: Option<(String, String)>,
    ) -> Result<QueryResult, Error> {
        let snap = self.topology.snapshot();
        // When the embedded Raft metastore is active, linearize all cluster-wide DDL through
        // Raft consensus so every node (including offline ones) applies the exact same DDL order
        // and canonical UUIDs.
        if let Some(bridge) = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            bridge.propose_and_apply_ddl(current_db, sql)?;
            match &invalidate {
                CacheInvalidation::Database(d) => {
                    for member in &snap.all_remote_members {
                        member.forget_database(d);
                        self.transport.on_database_dropped(&member.endpoint.id, d);
                    }
                }
                CacheInvalidation::Table(d, t) => {
                    for member in &snap.all_remote_members {
                        member.forget_table(d, t);
                    }
                }
                CacheInvalidation::None => {}
            }
            // Do not eagerly mark remote members as having `created_table`: Raft followers and
            // learners apply DDL asynchronously after commit, so the first remote write must still
            // verify or materialize the table on the target shard via `ensure_schema_on_member`.
            return Ok(QueryResult {
                columns: Vec::new(),
                types: Vec::new(),
                rows: Vec::new(),
            });
        }

        let local_res = local.query_local(sql, settings)?;

        match &invalidate {
            CacheInvalidation::Database(d) => {
                for member in &snap.all_remote_members {
                    member.forget_database(d);
                    self.transport.on_database_dropped(&member.endpoint.id, d);
                }
            }
            CacheInvalidation::Table(d, t) => {
                for member in &snap.all_remote_members {
                    member.forget_table(d, t);
                }
            }
            CacheInvalidation::None => {}
        }

        let mut fatal_err: Option<Error> = None;
        let mut active_members = Vec::with_capacity(snap.remote_shards.len());
        let mut tasks = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
            let member = Arc::clone(&shard.primary);
            if self.should_skip_known_offline(&member) {
                let err = offline_error(&member);
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Skipping DDL on offline node '{}': {}",
                        member.endpoint.id,
                        err.message()
                    ),
                );
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(err);
                }
                continue;
            }
            tasks.push((
                member.endpoint.clone(),
                current_db.to_owned(),
                sql.to_owned(),
                settings.to_vec(),
            ));
            active_members.push(member);
        }

        let results = Arc::clone(&self.transport).start_query_many(tasks).wait();
        for (member, res) in active_members.into_iter().zip(results) {
            match res {
                Ok(_) => {
                    if let Some((ref d, ref t)) = created_table {
                        member.mark_known_table(d, t);
                    }
                }
                Err(err) => {
                    if is_transport_error(&err) {
                        self.mark_remote_offline(&member, &err);
                    }
                    self.log(
                        ClusterLogLevel::Warning,
                        &format!(
                            "DDL on node '{}' failed (lazy sync will catch up): {err}",
                            member.endpoint.id
                        ),
                    );
                    if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                        fatal_err = Some(err);
                    }
                }
            }
        }

        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_res)
    }

    /**
     * Execute a mutating Wave 1 SQL RBAC statement cluster-wide without ever transmitting
     * plaintext passwords over Raft or inter-node RPCs.
     *
     * 1. Authorizes, validates, and pre-hashes any plaintext password locally via
     *    [`LocalExecutor::prepare_access_mutation`].
     * 2. When the embedded Raft metastore is attached, proposes the pre-hashed mutation
     *    through Raft and waits for local `AccessStore` catch-up.
     * 3. Otherwise (no metastore), executes the canonical pre-hashed SQL locally and
     *    broadcasts it to remote shard primaries.
     */
    pub(super) fn run_access_ddl(
        &self,
        local: &mut dyn LocalExecutor,
        current_db: &str,
        stmt: &Statement,
        settings: &[Setting],
    ) -> Result<QueryResult, Error> {
        if local.in_transaction() || local.active_dtx_id().is_some() {
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                "SQL access-control statements cannot run inside a transaction; run them outside BEGIN ... COMMIT.",
            ));
        }
        let mutation = local.prepare_access_mutation(stmt)?;
        if let Some(bridge) = self
            .metastore
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            bridge.propose_and_apply_access(mutation)?;
            return Ok(empty_query_result());
        }

        let canonical_sql = format_prehashed_access_sql(&mutation);
        let local_res = local.query_local(&canonical_sql, settings)?;
        let snap = self.topology.snapshot();
        let mut fatal_err: Option<Error> = None;
        let mut active_members = Vec::with_capacity(snap.remote_shards.len());
        let mut tasks = Vec::with_capacity(snap.remote_shards.len());
        for shard in &snap.remote_shards {
            let member = Arc::clone(&shard.primary);
            if self.should_skip_known_offline(&member) {
                let err = offline_error(&member);
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "Skipping SQL RBAC DDL on offline node '{}': {}",
                        member.endpoint.id,
                        err.message()
                    ),
                );
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(err);
                }
                continue;
            }
            tasks.push((
                member.endpoint.clone(),
                current_db.to_owned(),
                canonical_sql.clone(),
                settings.to_vec(),
            ));
            active_members.push(member);
        }

        let results = Arc::clone(&self.transport).start_query_many(tasks).wait();
        for (member, res) in active_members.into_iter().zip(results) {
            if let Err(err) = res {
                if is_transport_error(&err) {
                    self.mark_remote_offline(&member, &err);
                }
                self.log(
                    ClusterLogLevel::Warning,
                    &format!(
                        "SQL RBAC DDL on node '{}' failed: {err}",
                        member.endpoint.id
                    ),
                );
                if self.config.on_node_error == OnNodeError::Fail && fatal_err.is_none() {
                    fatal_err = Some(err);
                }
            }
        }
        if let Some(err) = fatal_err {
            return Err(err);
        }
        Ok(local_res)
    }

    pub(super) fn ensure_schema_on_member(
        &self,
        local: &mut dyn LocalExecutor,
        member: &RemoteMember,
        target_db: &str,
        table: &str,
        create_sql_cache: &mut Option<String>,
    ) -> Result<(), Error> {
        if member.has_known_table(target_db, table) {
            return Ok(());
        }
        let create_sql = match create_sql_cache {
            Some(cached) => cached.as_str(),
            None => {
                let fetched = fetch_local_create_table(local, target_db, table)?;
                *create_sql_cache = Some(fetched);
                create_sql_cache.as_deref().expect("just populated")
            }
        };
        if !target_db.eq_ignore_ascii_case("default") {
            let create_db_sql = format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                coordinator_sql::quote_identifier(target_db)
            );
            self.transport
                .query(&member.endpoint, "default", &create_db_sql, &[])?;
        }
        let create_table_if_not_exists =
            make_create_table_if_not_exists(create_sql, target_db, table);
        self.transport.query(
            &member.endpoint,
            target_db,
            &create_table_if_not_exists,
            &[],
        )?;
        member.mark_known_table(target_db, table);
        Ok(())
    }
}

/**
 * Render a pre-hashed [`coordinator_catalog::access::AccessMutation`] as canonical one-line SQL
 * using `WITH PASSWORD HASH` so plaintext credentials never cross inter-node RPC boundaries.
 */
fn format_prehashed_access_sql(mutation: &coordinator_catalog::access::AccessMutation) -> String {
    use coordinator_catalog::access::{
        AccessMutation, format_valid_until, format_wave2_mutation_sql,
    };
    use coordinator_sql::{
        AlterRoleStmt, AlterUserStmt, CreateRoleStmt, CreateUserStmt, DropRoleStmt, DropUserStmt,
        GrantPrivilegeSpec, GrantStmt, GrantTargetSpec, PasswordSpec, RevokeStmt, UserTarget,
        ValidUntilAction, format_alter_role, format_alter_user, format_create_role,
        format_create_user, format_drop_role, format_drop_user, format_grant, format_revoke,
    };
    if let Some(sql) = format_wave2_mutation_sql(mutation) {
        return sql;
    }
    match mutation {
        AccessMutation::CreateUser {
            name,
            if_not_exists,
            password_hash,
            is_admin,
            is_enabled,
            valid_until_ms,
        } => format_create_user(
            &CreateUserStmt {
                if_not_exists: *if_not_exists,
                name: name.clone(),
                password: password_hash.clone().map(PasswordSpec::Hash),
                valid_until: valid_until_ms.map(format_valid_until),
                is_enabled: *is_enabled,
                is_admin: *is_admin,
            },
            Layout::OneLine,
        ),
        AccessMutation::AlterUser {
            name,
            password_hash,
            valid_until,
            is_enabled,
            is_admin,
            rename_to,
            ..
        } => format_alter_user(
            &AlterUserStmt {
                target: UserTarget::Named(name.clone()),
                password: password_hash.clone().map(PasswordSpec::Hash),
                valid_until: valid_until.map(|opt| match opt {
                    Some(ms) => ValidUntilAction::Set(format_valid_until(ms)),
                    None => ValidUntilAction::Clear,
                }),
                is_enabled: *is_enabled,
                is_admin: *is_admin,
                rename_to: rename_to.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::DropUser {
            name, if_exists, ..
        } => format_drop_user(
            &DropUserStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::CreateRole {
            name,
            if_not_exists,
        } => format_create_role(
            &CreateRoleStmt {
                if_not_exists: *if_not_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::AlterRole { name, rename_to } => format_alter_role(
            &AlterRoleStmt {
                name: name.clone(),
                rename_to: rename_to.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::DropRole { name, if_exists } => format_drop_role(
            &DropRoleStmt {
                if_exists: *if_exists,
                name: name.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::GrantPrivileges {
            privileges,
            target,
            grantees,
            with_grant_option,
        } => format_grant(
            &GrantStmt::Privileges {
                privileges: GrantPrivilegeSpec::List(privileges.clone()),
                target: GrantTargetSpec {
                    object_kind: target.object_kind,
                    database: target.database.clone(),
                    object: target.object.clone(),
                },
                grantees: grantees.clone(),
                with_grant_option: *with_grant_option,
            },
            Layout::OneLine,
        ),
        AccessMutation::RevokePrivileges {
            privileges,
            target,
            grantees,
            grant_option_only,
        } => format_revoke(
            &RevokeStmt::Privileges {
                grant_option_only: *grant_option_only,
                privileges: GrantPrivilegeSpec::List(privileges.clone()),
                target: GrantTargetSpec {
                    object_kind: target.object_kind,
                    database: target.database.clone(),
                    object: target.object.clone(),
                },
                grantees: grantees.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::GrantRoles {
            roles,
            grantees,
            with_admin_option,
        } => format_grant(
            &GrantStmt::Roles {
                roles: roles.clone(),
                grantees: grantees.clone(),
                with_admin_option: *with_admin_option,
            },
            Layout::OneLine,
        ),
        AccessMutation::RevokeRoles {
            roles,
            grantees,
            admin_option_only,
        } => format_revoke(
            &RevokeStmt::Roles {
                admin_option_only: *admin_option_only,
                roles: roles.clone(),
                grantees: grantees.clone(),
            },
            Layout::OneLine,
        ),
        AccessMutation::CreateRowPolicy { .. }
        | AccessMutation::AlterRowPolicy { .. }
        | AccessMutation::DropRowPolicy { .. }
        | AccessMutation::CreateSettingsProfile { .. }
        | AccessMutation::AlterSettingsProfile { .. }
        | AccessMutation::DropSettingsProfile { .. }
        | AccessMutation::CreateQuota { .. }
        | AccessMutation::AlterQuota { .. }
        | AccessMutation::DropQuota { .. } => {
            unreachable!("Wave 2 mutations handled by format_wave2_mutation_sql above")
        }
    }
}

fn fetch_local_create_table(
    local: &mut dyn LocalExecutor,
    target_db: &str,
    table: &str,
) -> Result<String, Error> {
    let show_sql = format!(
        "SHOW CREATE TABLE {}.{}",
        coordinator_sql::quote_identifier(target_db),
        coordinator_sql::quote_identifier(table)
    );
    let res = local.query_local(&show_sql, &[])?;
    let bytes = res
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(|v| v.as_bytes())
        .ok_or_else(|| {
            Error::internal(format!(
                "SHOW CREATE TABLE {target_db}.{table} returned no definition"
            ))
        })?;
    Ok(String::from_utf8_lossy(bytes).into_owned())
}

/** Rewrite `SHOW CREATE TABLE` output into an idempotent `CREATE TABLE IF NOT EXISTS db.table ...` without UUID. */
pub fn make_create_table_if_not_exists(raw_sql: &str, db: &str, table: &str) -> String {
    if let Ok(ast) = parse(raw_sql)
        && let [coordinator_sql::Statement::CreateTable(create)] = ast.statements.as_slice()
    {
        let mut cloned = (**create).clone();
        cloned.if_not_exists = true;
        cloned.uuid = None;
        cloned.name = coordinator_sql::QualifiedName {
            schema: Some(db.to_owned()),
            name: table.to_owned(),
        };
        return format_create_table(&cloned, Layout::OneLine);
    }
    raw_sql.to_owned()
}
