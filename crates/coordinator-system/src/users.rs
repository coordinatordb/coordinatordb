/*!
 * `system.users`: configured SQL and `users.xml` user accounts (password hashes are never exposed).
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemUser};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** Column index of `user_name` (primary lookup key for pushdown filters). */
const USER_NAME: usize = 0;

/** The columns of `system.users`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("user_name", "String", "User account name."),
    SystemColumn::new(
        "source",
        "LowCardinality(String)",
        "Origin of the user entry: 'sql' or 'config'.",
    ),
    SystemColumn::new(
        "is_admin",
        "Bool",
        "Whether the user holds unrestricted ADMIN status.",
    ),
    SystemColumn::new(
        "is_enabled",
        "Bool",
        "Whether the user account is currently enabled.",
    ),
    SystemColumn::new(
        "valid_until",
        "Nullable(DateTime64(3))",
        "UTC expiration timestamp in milliseconds, or NULL when the account does not expire.",
    ),
    SystemColumn::new(
        "auth_type",
        "LowCardinality(String)",
        "Configured credential verifier type: 'argon2id', 'sha256', or 'none'.",
    ),
];

/** `system.users`. */
pub(crate) struct Users;

impl SystemTable for Users {
    fn name(&self) -> &'static str {
        "users"
    }

    fn engine(&self) -> &'static str {
        "SystemUsers"
    }

    fn comment(&self) -> &'static str {
        "Contains SQL-managed and static configuration user accounts without password material."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[USER_NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .users()
            .into_iter()
            .filter(|user| filter.allows(USER_NAME, user.user_name.as_bytes()))
            .map(Object::User)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::User(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemUser, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.user_name))
        .put(|| string(&info.source))
        .put(|| flag(info.is_admin))
        .put(|| flag(info.is_enabled))
        .put(|| info.valid_until_ms.map_or(Value::Null, Value::Int64))
        .put(|| string(&info.auth_type));
    row.finish()
}
