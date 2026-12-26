/*!
 * HTTP and native users read once at server startup.
 * The file defines named `<roles>` and `<users>` with SHA-256 password hashes,
 * explicit `<admin>` access, and role-based per-privilege object grants.
 */

use crate::CliResult;
use crate::config::SecurityConfig;
use coordinator::{
    Error, ErrorCode, GrantObjectKind, GrantTarget, GranteeKind, Privilege, RESERVED_NODE_USER,
    StaticAccessLayer,
};
use roxmltree::{Document, Node};
#[cfg(test)]
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::ErrorKind;
use std::path::Path;
#[cfg(test)]
use subtle::ConstantTimeEq;

/** The dummy hash used to verify an unknown user's password without an early exit. */
#[cfg(test)]
const UNKNOWN_USER_HASH: [u8; 32] = [0; 32];

/** Shared usernames, parsed SHA-256 hashes, admin flags, and RBAC role assignments. */
#[derive(Debug, Default, Clone)]
pub(crate) struct Users {
    hashes: BTreeMap<String, [u8; 32]>,
    admins: BTreeSet<String>,
    roles: BTreeMap<String, Role>,
    user_roles: BTreeMap<String, BTreeSet<String>>,
}

#[derive(Debug, Default, Clone)]
struct Role {
    privileges: BTreeMap<Privilege, Grants>,
}

#[derive(Debug, Default, Clone)]
struct Grants {
    tables: BTreeSet<(String, String)>,
    table_databases: BTreeSet<String>,
    dictionaries: BTreeSet<(String, String)>,
    dictionary_databases: BTreeSet<String>,
    procedures: BTreeSet<(String, String)>,
    procedure_databases: BTreeSet<String>,
    all: bool,
}

#[cfg(test)]
impl Grants {
    fn allows(&self, database: &str, object: &str, dictionary: bool) -> bool {
        if self.all {
            return true;
        }
        if dictionary {
            self.dictionary_databases.contains(database)
                || self
                    .dictionaries
                    .contains(&(database.to_string(), object.to_string()))
        } else {
            self.table_databases.contains(database)
                || self
                    .tables
                    .contains(&(database.to_string(), object.to_string()))
                || self.procedure_databases.contains(database)
                || self
                    .procedures
                    .contains(&(database.to_string(), object.to_string()))
        }
    }
}

impl Users {
    /** Number of configured user accounts loaded from `users.xml`. */
    pub(crate) fn len(&self) -> usize {
        self.hashes.len()
    }

    /**
     * Convert parsed `users.xml` definitions into the read-only startup [`StaticAccessLayer`]
     * installed on [`coordinator::AccessStore`].
     */
    pub(crate) fn into_static_access_layer(self) -> StaticAccessLayer {
        let mut layer = StaticAccessLayer::default();
        for (name, hash) in self.hashes {
            let is_admin = self.admins.contains(&name);
            layer.insert_sha256_user(name, hash, is_admin);
        }
        for (role_name, role) in self.roles {
            layer.insert_role(role_name.clone());
            for (privilege, grants) in role.privileges {
                if grants.all {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget::global(),
                        false,
                    );
                }
                for db in grants.table_databases {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget {
                            object_kind: GrantObjectKind::Table,
                            database: Some(db),
                            object: None,
                        },
                        false,
                    );
                }
                for (db, tbl) in grants.tables {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget {
                            object_kind: GrantObjectKind::Table,
                            database: Some(db),
                            object: Some(tbl),
                        },
                        false,
                    );
                }
                for db in grants.dictionary_databases {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget {
                            object_kind: GrantObjectKind::Dictionary,
                            database: Some(db),
                            object: None,
                        },
                        false,
                    );
                }
                for (db, dict) in grants.dictionaries {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget {
                            object_kind: GrantObjectKind::Dictionary,
                            database: Some(db),
                            object: Some(dict),
                        },
                        false,
                    );
                }
                for db in grants.procedure_databases {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget {
                            object_kind: GrantObjectKind::Procedure,
                            database: Some(db),
                            object: None,
                        },
                        false,
                    );
                }
                for (db, proc_name) in grants.procedures {
                    layer.insert_grant(
                        GranteeKind::Role,
                        role_name.clone(),
                        privilege,
                        GrantTarget {
                            object_kind: GrantObjectKind::Procedure,
                            database: Some(db),
                            object: Some(proc_name),
                        },
                        false,
                    );
                }
            }
        }
        for (username, assigned_roles) in self.user_roles {
            for role_name in assigned_roles {
                layer.insert_role_grant(GranteeKind::User, username.clone(), role_name, false);
            }
        }
        layer
    }
}

#[cfg(test)]
impl Users {
    /** Whether the configured user set is empty and anonymous access is allowed. */
    pub(crate) fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /**
     * Verify a password without an early exit when the hashes differ.
     * An unknown name uses a dummy hash, so verification still performs SHA-256 and comparison.
     */
    pub(crate) fn verify(&self, username: &str, password: &str) -> bool {
        let actual = Sha256::digest(password.as_bytes());
        let expected = self.hashes.get(username).unwrap_or(&UNKNOWN_USER_HASH);
        bool::from(expected.as_slice().ct_eq(actual.as_slice()))
    }

    /**
     * Resolve a privilege for `user`.
     * Admins receive every privilege; non-admins are fail-closed and receive only
     * the privileges granted by their assigned roles.
     */
    fn role_allows(
        &self,
        user: &str,
        privilege: Privilege,
        database: &str,
        object: &str,
        dictionary: bool,
    ) -> bool {
        if self.admins.contains(user) {
            return true;
        }
        let Some(assigned) = self.user_roles.get(user) else {
            return false;
        };
        assigned.iter().any(|name| {
            self.roles.get(name).is_some_and(|role| {
                role.privileges
                    .get(&privilege)
                    .is_some_and(|grants| grants.allows(database, object, dictionary))
            })
        })
    }

    /** Return whether `user` is an administrator or holds the `<system>true</system>` privilege. */
    pub(crate) fn has_admin_or_system(&self, user: &str) -> bool {
        self.role_allows(user, Privilege::System, "system", "*", false)
    }

    /**
     * Authenticate decoded HTTP or native credentials under the shared access rules.
     * An empty user set permits only anonymous `default` with an empty password.
     *
     * # Errors
     *
     * Returns `AUTHENTICATION_REQUIRED` for a missing username and
     * `AUTHENTICATION_FAILED` for credentials that do not match the configured rules.
     */
    pub(crate) fn authenticate(&self, username: &str, password: &str) -> CliResult<()> {
        if username.is_empty() {
            return Err(Error::new(
                ErrorCode::AuthenticationRequired,
                "Access requires credentials",
            ));
        }
        let accepted = if self.is_empty() {
            username == "default" && password.is_empty()
        } else {
            self.verify(username, password)
        };
        if accepted {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::AuthenticationFailed,
                "Authentication failed",
            ))
        }
    }
}

/**
 * Persistent system tables that store cross-user data without row-level user filtering.
 * (`running_queries` and `client_connections` enforce row-level user scoping in `StorageSystem`.)
 */
#[cfg(test)]
fn is_private_system_table(object: &str) -> bool {
    matches!(object, "client_history" | "query_log")
}

#[cfg(test)]
impl coordinator::SelectAccess for Users {
    fn table_allowed(&self, user: &str, database: &str, object: &str) -> bool {
        if database == "system" {
            if is_private_system_table(object) {
                return self.is_empty()
                    || self.role_allows(user, Privilege::System, database, object, false)
                    || self.role_allows(user, Privilege::Select, database, object, false);
            }
            return true;
        }
        self.is_empty() || self.role_allows(user, Privilege::Select, database, object, false)
    }

    fn dictionary_allowed(&self, user: &str, database: &str, object: &str) -> bool {
        self.is_empty() || self.role_allows(user, Privilege::Select, database, object, true)
    }

    fn statement_allowed(
        &self,
        user: &str,
        privilege: Privilege,
        database: &str,
        object: &str,
    ) -> bool {
        self.is_empty() || self.role_allows(user, privilege, database, object, false)
    }
}

/**
 * Read the users selected by the server `<security>` configuration.
 * A missing implicit `users.xml` means an empty set; an explicit file is required.
 *
 * # Errors
 *
 * Returns `IO_ERROR` for read failures and `CONFIGURATION_ERROR` for XML schema violations.
 */
pub(crate) fn load(config: &SecurityConfig) -> CliResult<Users> {
    let Some(path) = &config.users_file else {
        return Ok(Users::default());
    };
    match std::fs::read_to_string(path) {
        Ok(text) => parse(&text, path),
        Err(error) if error.kind() == ErrorKind::NotFound && !config.users_file_explicit => {
            Ok(Users::default())
        }
        Err(error) => {
            Err(Error::from(error).with_context(format!("cannot read {}", path.display())))
        }
    }
}

/** Parse strict object-based user XML; `path` provides the file name and position in diagnostics. */
fn parse(text: &str, path: &Path) -> CliResult<Users> {
    let document = Document::parse(text).map_err(|error| {
        Error::new(
            ErrorCode::ConfigurationError,
            format!("cannot parse {}: {error}", path.display()),
        )
    })?;
    let file = File {
        path,
        document: &document,
    };
    let root = document.root_element();
    if root.tag_name().name() != "coordinator" {
        return Err(file.invalid(
            root,
            format_args!(
                "root element must be <coordinator>, not <{}>",
                root.tag_name().name()
            ),
        ));
    }
    file.no_attributes(root)?;
    let sections = file.elements(root)?;
    let mut users_el = None;
    let mut roles_el = None;
    for section in sections {
        let slot = match section.tag_name().name() {
            "users" => &mut users_el,
            "roles" => &mut roles_el,
            _ => {
                return Err(file.invalid(
                    section,
                    format_args!(
                        "expected <users> or <roles>, not <{}>",
                        section.tag_name().name()
                    ),
                ));
            }
        };
        if slot.replace(section).is_some() {
            let message = if section.tag_name().name() == "users" {
                "expected exactly one <users>"
            } else {
                "<roles> is repeated"
            };
            return Err(file.invalid(section, format_args!("{message}")));
        }
    }
    let users_el =
        users_el.ok_or_else(|| file.invalid(root, format_args!("expected exactly one <users>")))?;
    file.no_attributes(users_el)?;
    if let Some(roles_el) = roles_el {
        file.no_attributes(roles_el)?;
    }

    let roles = match roles_el {
        Some(roles_el) => parse_roles(&file, roles_el)?,
        None => BTreeMap::new(),
    };

    let mut hashes = BTreeMap::new();
    let mut admins = BTreeSet::new();
    let mut user_roles = BTreeMap::new();

    for user in file.elements(users_el)? {
        if user.tag_name().name() != "user" {
            return Err(file.invalid(
                user,
                format_args!(
                    "expected <user> inside <users>, not <{}>",
                    user.tag_name().name()
                ),
            ));
        }
        file.no_attributes(user)?;
        let mut username: Option<String> = None;
        let mut password_node: Option<Node<'_, '_>> = None;
        let mut admin: Option<bool> = None;
        let mut roles_node: Option<Node<'_, '_>> = None;

        for option in file.elements(user)? {
            let key = option.tag_name().name();
            match key {
                "name" => {
                    let value = file.value(option)?;
                    if username.replace(value.to_owned()).is_some() {
                        return Err(file.invalid(option, format_args!("<name> is repeated")));
                    }
                }
                "password_sha256" => {
                    if password_node.replace(option).is_some() {
                        return Err(
                            file.invalid(option, format_args!("<password_sha256> is repeated"))
                        );
                    }
                }
                "admin" => {
                    let value = file.value(option)?;
                    let flag = parse_bool(&file, option, value)?;
                    if admin.replace(flag).is_some() {
                        return Err(file.invalid(option, format_args!("<admin> is repeated")));
                    }
                }
                "roles" => {
                    if roles_node.replace(option).is_some() {
                        return Err(file.invalid(option, format_args!("<roles> is repeated")));
                    }
                }
                _ => {
                    return Err(
                        file.invalid(option, format_args!("unknown setting <{key}> in <user>"))
                    );
                }
            }
        }

        let username =
            username.ok_or_else(|| file.invalid(user, format_args!("<user> requires <name>")))?;
        if username == RESERVED_NODE_USER {
            return Err(file.invalid(
                user,
                format_args!("user name {RESERVED_NODE_USER} is reserved for cluster auth"),
            ));
        }
        if roles.contains_key(&username) {
            return Err(file.invalid(
                user,
                format_args!("user {username} collides with a role of the same name"),
            ));
        }
        if hashes.contains_key(&username) {
            return Err(file.invalid(user, format_args!("user {username} is repeated")));
        }
        let password_node = password_node.ok_or_else(|| {
            file.invalid(
                user,
                format_args!("user {username} requires <password_sha256>"),
            )
        })?;
        let hash = parse_sha256_hex(&file, password_node)?;

        let is_admin = admin.unwrap_or(false);
        if is_admin && roles_node.is_some() {
            return Err(file.invalid(
                user,
                format_args!("user {username} cannot combine <admin>true</admin> with <roles>"),
            ));
        }

        hashes.insert(username.clone(), hash);
        if is_admin {
            admins.insert(username);
        } else if let Some(assigned) = roles_node {
            let names = parse_user_roles(&file, assigned, &username, &roles)?;
            user_roles.insert(username, names);
        }
    }

    Ok(Users {
        hashes,
        admins,
        roles,
        user_roles,
    })
}

fn parse_sha256_hex(file: &File<'_, '_>, option: Node<'_, '_>) -> CliResult<[u8; 32]> {
    let value = file.value(option)?;
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(file.invalid(
            option,
            format_args!(
                "<password_sha256> must contain exactly 64 lowercase hexadecimal characters"
            ),
        ));
    }
    let mut hash = [0; 32];
    for (index, byte) in hash.iter_mut().enumerate() {
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            _ => unreachable!("hash alphabet checked above"),
        };
        *byte = (digit(value.as_bytes()[index * 2]) << 4) | digit(value.as_bytes()[index * 2 + 1]);
    }
    Ok(hash)
}

fn parse_bool(file: &File<'_, '_>, option: Node<'_, '_>, value: &str) -> CliResult<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(file.invalid(
            option,
            format_args!(
                "<{}> must be true or false, not \"{value}\"",
                option.tag_name().name()
            ),
        )),
    }
}

/** Read named `<role>` definitions and their object or system privileges. */
fn parse_roles(file: &File<'_, '_>, roles: Node<'_, '_>) -> CliResult<BTreeMap<String, Role>> {
    let mut result = BTreeMap::new();
    for role in file.elements(roles)? {
        if role.tag_name().name() != "role" {
            return Err(file.invalid(
                role,
                format_args!(
                    "expected <role> inside <roles>, not <{}>",
                    role.tag_name().name()
                ),
            ));
        }
        file.no_attributes(role)?;
        let mut name: Option<String> = None;
        let mut privilege_nodes: Vec<(Privilege, Node<'_, '_>)> = Vec::new();
        let mut seen_privileges = BTreeSet::new();

        for child in file.elements(role)? {
            let key = child.tag_name().name();
            if key == "name" {
                let value = file.value(child)?;
                if name.replace(value.to_owned()).is_some() {
                    return Err(file.invalid(child, format_args!("<name> is repeated")));
                }
                continue;
            }
            let privilege = match key {
                "select" => Privilege::Select,
                "insert" => Privilege::Insert,
                "update" => Privilege::Update,
                "delete" => Privilege::Delete,
                "create" => Privilege::Create,
                "drop" => Privilege::Drop,
                "alter" => Privilege::Alter,
                "optimize" => Privilege::Optimize,
                "system" => Privilege::System,
                "access" => Privilege::Access,
                "execute" => Privilege::Execute,
                "backup" => Privilege::Backup,
                "restore" => Privilege::Restore,
                _ => {
                    return Err(
                        file.invalid(child, format_args!("unknown privilege <{key}> in <role>"))
                    );
                }
            };
            if !seen_privileges.insert(privilege) {
                return Err(file.invalid(
                    child,
                    format_args!("privilege {} is repeated in <role>", privilege.as_str()),
                ));
            }
            privilege_nodes.push((privilege, child));
        }

        let name =
            name.ok_or_else(|| file.invalid(role, format_args!("<role> requires <name>")))?;
        if name == RESERVED_NODE_USER {
            return Err(file.invalid(
                role,
                format_args!("role name {RESERVED_NODE_USER} is reserved for cluster auth"),
            ));
        }
        if result.contains_key(&name) {
            return Err(file.invalid(role, format_args!("role {name} is repeated")));
        }

        let mut privileges = BTreeMap::new();
        for (privilege, node) in privilege_nodes {
            let grants = parse_role_grants(file, node, privilege, &name)?;
            privileges.insert(privilege, grants);
        }
        result.insert(name, Role { privileges });
    }
    Ok(result)
}

/** Read one privilege's grants (`<system>true|false</system>`, `<access>true|false</access>`, or object targets). */
fn parse_role_grants(
    file: &File<'_, '_>,
    grant: Node<'_, '_>,
    privilege: Privilege,
    role: &str,
) -> CliResult<Grants> {
    if matches!(privilege, Privilege::System | Privilege::Access) {
        let value = file.value(grant)?;
        let allowed = parse_bool(file, grant, value)?;
        return Ok(Grants {
            all: allowed,
            ..Grants::default()
        });
    }
    if privilege == Privilege::Select {
        return parse_select(file, grant, role);
    }
    if privilege == Privilege::Execute {
        file.no_attributes(grant)?;
        let has_elements = grant.children().any(|n| n.is_element());
        if !has_elements {
            let value = file.value(grant)?;
            let allowed = parse_bool(file, grant, value)?;
            return Ok(Grants {
                all: allowed,
                ..Grants::default()
            });
        }
        let mut grants = Grants::default();
        for object in file.elements(grant)? {
            let tag = object.tag_name().name();
            let kind = match tag {
                "procedure" => GrantObjectKind::Procedure,
                "table" => GrantObjectKind::Table,
                _ => {
                    return Err(file.invalid(
                        object,
                        format_args!(
                            "expected <procedure> or <table> in <execute> for role {role}"
                        ),
                    ));
                }
            };
            let (database, name) = parse_target(file, object, role)?;
            insert_target(&mut grants, database, name, kind);
        }
        return Ok(grants);
    }
    if matches!(privilege, Privilege::Backup | Privilege::Restore) {
        file.no_attributes(grant)?;
        let has_elements = grant.children().any(|n| n.is_element());
        if !has_elements {
            let value = file.value(grant)?;
            let allowed = parse_bool(file, grant, value)?;
            return Ok(Grants {
                all: allowed,
                ..Grants::default()
            });
        }
        let mut grants = Grants::default();
        for object in file.elements(grant)? {
            if object.tag_name().name() != "table" {
                return Err(file.invalid(
                    object,
                    format_args!(
                        "expected <table> in <{}> for role {role}",
                        grant.tag_name().name()
                    ),
                ));
            }
            let (database, name) = parse_target(file, object, role)?;
            insert_target(&mut grants, database, name, GrantObjectKind::Table);
        }
        return Ok(grants);
    }
    file.no_attributes(grant)?;
    let mut grants = Grants::default();
    for object in file.elements(grant)? {
        if object.tag_name().name() != "table" {
            return Err(file.invalid(object, format_args!("expected <table> in role {role}")));
        }
        let (database, name) = parse_target(file, object, role)?;
        insert_target(&mut grants, database, name, GrantObjectKind::Table);
    }
    Ok(grants)
}

/** Parse one qualified target: `database.object`, `database.*`, or `*.*`. */
fn parse_target<'a, 'input>(
    file: &File<'a, 'input>,
    object: Node<'a, 'input>,
    role: &str,
) -> CliResult<(&'a str, &'a str)> {
    let qualified = file.value(object)?;
    let Some((database, name)) = qualified.rsplit_once('.') else {
        return Err(file.invalid(
            object,
            format_args!("role {role} has an unqualified object"),
        ));
    };
    if database.is_empty() || name.is_empty() {
        return Err(file.invalid(object, format_args!("empty database or object name")));
    }
    if database == "*" && name != "*" {
        return Err(file.invalid(
            object,
            format_args!(
                "wildcard database requires *.* rather than \"{qualified}\" in role {role}"
            ),
        ));
    }
    Ok((database, name))
}

fn insert_target(grants: &mut Grants, database: &str, name: &str, kind: GrantObjectKind) {
    if database == "*" && name == "*" {
        grants.all = true;
    } else if name == "*" {
        match kind {
            GrantObjectKind::Table => {
                grants.table_databases.insert(database.to_string());
            }
            GrantObjectKind::Dictionary => {
                grants.dictionary_databases.insert(database.to_string());
            }
            GrantObjectKind::Procedure => {
                grants.procedure_databases.insert(database.to_string());
            }
        }
    } else {
        match kind {
            GrantObjectKind::Table => {
                grants
                    .tables
                    .insert((database.to_string(), name.to_string()));
            }
            GrantObjectKind::Dictionary => {
                grants
                    .dictionaries
                    .insert((database.to_string(), name.to_string()));
            }
            GrantObjectKind::Procedure => {
                grants
                    .procedures
                    .insert((database.to_string(), name.to_string()));
            }
        }
    }
}

/** Resolve one user's role names, rejecting unknown and repeated assignments. */
fn parse_user_roles(
    file: &File<'_, '_>,
    assigned: Node<'_, '_>,
    username: &str,
    roles: &BTreeMap<String, Role>,
) -> CliResult<BTreeSet<String>> {
    file.no_attributes(assigned)?;
    let mut result = BTreeSet::new();
    for role in file.elements(assigned)? {
        if role.tag_name().name() != "role" {
            return Err(file.invalid(role, format_args!("expected <role> in user {username}")));
        }
        let name = file.value(role)?;
        if !roles.contains_key(name) {
            return Err(file.invalid(
                role,
                format_args!("user {username} has unknown role {name}"),
            ));
        }
        if !result.insert(name.to_string()) {
            return Err(file.invalid(role, format_args!("user {username} repeats role {name}")));
        }
    }
    Ok(result)
}

/** Read a role's `<select>` allow-list of `<table>` and `<dictionary>` targets. */
fn parse_select(file: &File<'_, '_>, select: Node<'_, '_>, role: &str) -> CliResult<Grants> {
    file.no_attributes(select)?;
    let mut grants = Grants::default();
    for object in file.elements(select)? {
        let kind = match object.tag_name().name() {
            "table" => GrantObjectKind::Table,
            "dictionary" => GrantObjectKind::Dictionary,
            _ => {
                return Err(file.invalid(
                    object,
                    format_args!("expected <table> or <dictionary> in <select>"),
                ));
            }
        };
        let (database, name) = parse_target(file, object, role)?;
        insert_target(&mut grants, database, name, kind);
    }
    Ok(grants)
}

/** XML parsing context: the path and document for precise diagnostics. */
struct File<'a, 'input> {
    path: &'a Path,
    document: &'a Document<'input>,
}

impl<'a, 'input> File<'a, 'input> {
    /** Return child elements, rejecting any non-whitespace text. */
    fn elements(&self, parent: Node<'a, 'input>) -> CliResult<Vec<Node<'a, 'input>>> {
        let mut elements = Vec::new();
        for child in parent.children() {
            if child.is_element() {
                elements.push(child);
            } else if child.is_text() && child.text().is_some_and(|text| !text.trim().is_empty()) {
                return Err(self.invalid(
                    child,
                    format_args!("unexpected text in <{}>", parent.tag_name().name()),
                ));
            }
        }
        Ok(elements)
    }

    /** Read an element's single nonempty text value. */
    fn value(&self, option: Node<'a, 'input>) -> CliResult<&'a str> {
        self.no_attributes(option)?;
        if let Some(child) = option.children().find(Node::is_element) {
            return Err(self.invalid(
                child,
                format_args!(
                    "<{}> must contain text, not <{}>",
                    option.tag_name().name(),
                    child.tag_name().name()
                ),
            ));
        }
        let mut texts = option
            .children()
            .filter(Node::is_text)
            .filter_map(|child| child.text())
            .filter(|text| !text.trim().is_empty());
        let (Some(value), None) = (texts.next(), texts.next()) else {
            return Err(self.invalid(
                option,
                format_args!("<{}> must contain a single value", option.tag_name().name()),
            ));
        };
        Ok(value.trim())
    }

    /** Reject an element's first attribute. */
    fn no_attributes(&self, node: Node<'a, 'input>) -> CliResult<()> {
        match node.attributes().next() {
            Some(attribute) => Err(self.invalid(
                node,
                format_args!(
                    "<{}> does not accept attributes, including {}",
                    node.tag_name().name(),
                    attribute.name()
                ),
            )),
            None => Ok(()),
        }
    }

    /** Build `CONFIGURATION_ERROR` with the node's file and position. */
    fn invalid(&self, node: Node<'a, 'input>, message: fmt::Arguments<'_>) -> Error {
        let position = self.document.text_pos_at(node.range().start);
        Error::new(
            ErrorCode::ConfigurationError,
            format!("invalid {}: {message} at {position}", self.path.display()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "/etc/coordinator/users.xml";

    fn parse_text(text: &str) -> CliResult<Users> {
        parse(text, Path::new(PATH))
    }

    #[test]
    fn users_verify_passwords_and_special_names() {
        let hash = format!("{:x}", Sha256::digest(b"secret"));
        let users = parse_text(&format!(
            "<coordinator><users>\
               <user><name>alice@corp.com</name><password_sha256>{hash}</password_sha256><admin>true</admin></user>\
             </users></coordinator>"
        ))
        .unwrap();
        assert!(!users.is_empty());
        assert!(users.verify("alice@corp.com", "secret"));
        assert!(!users.verify("alice@corp.com", "wrong"));
        assert!(!users.verify("unknown", "secret"));
        assert!(users.authenticate("alice@corp.com", "secret").is_ok());
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "alice@corp.com",
            "default",
            "anything"
        ));
        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "alice@corp.com",
            Privilege::System,
            "default",
            "*"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "alice@corp.com",
            "system",
            "client_history"
        ));
        assert_eq!(
            users
                .authenticate("alice@corp.com", "wrong")
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            users.authenticate("", "").unwrap_err().error_code(),
            ErrorCode::AuthenticationRequired
        );
        let anonymous = Users::default();
        assert!(anonymous.is_empty());
        assert!(anonymous.authenticate("default", "").is_ok());
        assert_eq!(
            anonymous
                .authenticate("default", "wrong")
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );
        assert_eq!(
            anonymous
                .authenticate("alice", "")
                .unwrap_err()
                .error_code(),
            ErrorCode::AuthenticationFailed
        );
    }

    #[test]
    fn user_without_admin_or_roles_is_fail_closed() {
        let hash = "a".repeat(64);
        let users = parse_text(&format!(
            "<coordinator><users>\
               <user><name>restricted</name><password_sha256>{hash}</password_sha256></user>\
             </users></coordinator>"
        ))
        .unwrap();
        // Public system catalog stays readable for tooling.
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "restricted",
            "system",
            "table_catalog"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "restricted",
            "system",
            "client_connections"
        ));
        // Private system tables and user objects are denied by default.
        assert!(!coordinator::SelectAccess::table_allowed(
            &users,
            "restricted",
            "system",
            "client_history"
        ));
        assert!(!coordinator::SelectAccess::table_allowed(
            &users,
            "restricted",
            "default",
            "public"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "restricted",
            Privilege::Insert,
            "default",
            "public"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "restricted",
            Privilege::System,
            "default",
            "*"
        ));
    }

    #[test]
    fn roles_support_database_wildcards_dictionaries_and_system_boolean() {
        let hash = "a".repeat(64);
        let users = parse_text(&format!(
            "<coordinator>\
               <roles>\
                 <role>\
                   <name>reader</name>\
                   <select>\
                     <table>default.public</table>\
                     <table>analytics.*</table>\
                     <dictionary>default.allowed_dictionary</dictionary>\
                     <dictionary>analytics.*</dictionary>\
                   </select>\
                 </role>\
                 <role>\
                   <name>writer</name>\
                   <select><table>*.*</table></select>\
                   <insert><table>default.public</table><table>staging.*</table></insert>\
                 </role>\
                 <role>\
                   <name>operator</name>\
                   <system>true</system>\
                 </role>\
               </roles>\
               <users>\
                 <user><name>alice</name><password_sha256>{hash}</password_sha256><roles><role>reader</role></roles></user>\
                 <user><name>bob</name><password_sha256>{hash}</password_sha256><roles><role>writer</role></roles></user>\
                 <user><name>ops</name><password_sha256>{hash}</password_sha256><roles><role>operator</role></roles></user>\
               </users>\
             </coordinator>"
        ))
        .unwrap();

        assert!(coordinator::SelectAccess::table_allowed(
            &users, "alice", "default", "public"
        ));
        assert!(!coordinator::SelectAccess::table_allowed(
            &users, "alice", "default", "secret"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "alice",
            "analytics",
            "daily_metrics"
        ));
        assert!(coordinator::SelectAccess::dictionary_allowed(
            &users,
            "alice",
            "default",
            "allowed_dictionary"
        ));
        assert!(coordinator::SelectAccess::dictionary_allowed(
            &users,
            "alice",
            "analytics",
            "any_dict"
        ));
        assert!(!coordinator::SelectAccess::dictionary_allowed(
            &users,
            "alice",
            "default",
            "blocked_dictionary"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Insert,
            "default",
            "public"
        ));

        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "bob",
            Privilege::Insert,
            "default",
            "public"
        ));
        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "bob",
            Privilege::Insert,
            "staging",
            "events"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "bob",
            Privilege::Drop,
            "default",
            "public"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "bob",
            "analytics",
            "anything"
        ));

        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "ops",
            Privilege::System,
            "default",
            "*"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "ops",
            "system",
            "client_history"
        ));
        assert!(!coordinator::SelectAccess::table_allowed(
            &users, "ops", "default", "public"
        ));
    }

    #[test]
    fn roles_support_execute_privilege_for_procedures() {
        let hash = "a".repeat(64);
        let users = parse_text(&format!(
            "<coordinator>\
               <roles>\
                 <role>\
                   <name>runner</name>\
                   <execute>\
                     <procedure>default.transfer</procedure>\
                     <procedure>analytics.*</procedure>\
                   </execute>\
                 </role>\
                 <role>\
                   <name>super_runner</name>\
                   <execute>true</execute>\
                 </role>\
               </roles>\
               <users>\
                 <user><name>alice</name><password_sha256>{hash}</password_sha256><roles><role>runner</role></roles></user>\
                 <user><name>bob</name><password_sha256>{hash}</password_sha256><roles><role>super_runner</role></roles></user>\
               </users>\
             </coordinator>"
        ))
        .unwrap();

        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Execute,
            "default",
            "transfer"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Execute,
            "default",
            "other"
        ));
        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Execute,
            "analytics",
            "anything"
        ));
        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Execute,
            "analytics",
            "*"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Execute,
            "default",
            "*"
        ));
        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "bob",
            Privilege::Execute,
            "default",
            "*"
        ));
        assert!(coordinator::SelectAccess::statement_allowed(
            &users,
            "bob",
            Privilege::Execute,
            "any_db",
            "any_proc"
        ));

        let err = parse_text(&format!(
            "<coordinator>\
               <roles><role><name>bad</name><execute><view>default.v</view></execute></role></roles>\
               <users><user><name>u</name><password_sha256>{hash}</password_sha256></user></users>\
             </coordinator>"
        ))
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
    }

    #[test]
    fn user_xml_is_strict() {
        let hash = "a".repeat(64);
        let user =
            format!("<user><name>alice</name><password_sha256>{hash}</password_sha256></user>");
        let duplicate = format!("<coordinator><users>{user}{user}</users></coordinator>");
        for (text, expected) in [
            ("<server/>", "root element must be <coordinator>"),
            ("<coordinator/>", "expected exactly one <users>"),
            (
                "<coordinator><users/><users/></coordinator>",
                "expected exactly one <users>",
            ),
            (
                "<coordinator><users><alice/></users></coordinator>",
                "expected <user> inside <users>, not <alice>",
            ),
            (duplicate.as_str(), "user alice is repeated"),
            (
                "<coordinator><users><user/></users></coordinator>",
                "<user> requires <name>",
            ),
            (
                "<coordinator><users><user><name>alice</name></user></users></coordinator>",
                "user alice requires <password_sha256>",
            ),
            (
                "<coordinator><users><user><name>alice</name><password>secret</password></user></users></coordinator>",
                "unknown setting <password> in <user>",
            ),
            (
                "<coordinator><users><user><name>alice</name><password_sha256>ABC</password_sha256></user></users></coordinator>",
                "must contain exactly 64 lowercase hexadecimal characters",
            ),
            (
                "<coordinator><users><user><name>alice</name><password_sha256>gg</password_sha256></user></users></coordinator>",
                "must contain exactly 64 lowercase hexadecimal characters",
            ),
            (
                &format!(
                    "<coordinator><roles><role><name>r</name></role></roles><users>\
                     <user><name>alice</name><password_sha256>{hash}</password_sha256><admin>true</admin><roles><role>r</role></roles></user>\
                     </users></coordinator>"
                ),
                "cannot combine <admin>true</admin> with <roles>",
            ),
            (
                &format!(
                    "<coordinator><roles><role><name>r</name><select><table>*.events</table></select></role></roles>\
                     <users><user><name>alice</name><password_sha256>{hash}</password_sha256></user></users></coordinator>"
                ),
                "wildcard database requires *.*",
            ),
            (
                &format!(
                    "<coordinator><roles><role><name>r</name><system><table>*.*</table></system></role></roles>\
                     <users><user><name>alice</name><password_sha256>{hash}</password_sha256></user></users></coordinator>"
                ),
                "<system> must contain text, not <table>",
            ),
        ] {
            let error = parse_text(text).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.message().contains(expected), "{error}");
        }

        let mut config = SecurityConfig {
            users_file: Some("/nonexistent/coordinator/users.xml".into()),
            ..SecurityConfig::default()
        };
        assert!(load(&config).unwrap().is_empty());
        config.users_file_explicit = true;
        let error = load(&config).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
    }

    #[test]
    fn query_log_requires_system_or_explicit_select_grant() {
        let hash = "a".repeat(64);
        let users = parse_text(&format!(
            "<coordinator>\
               <roles>\
                 <role><name>reader</name><select><table>default.*</table></select></role>\
                 <role><name>log_reader</name><select><table>system.query_log</table></select></role>\
                 <role><name>sys_ops</name><system>true</system></role>\
               </roles>\
               <users>\
                 <user><name>admin</name><password_sha256>{hash}</password_sha256><admin>true</admin></user>\
                 <user><name>plain</name><password_sha256>{hash}</password_sha256><roles><role>reader</role></roles></user>\
                 <user><name>auditor</name><password_sha256>{hash}</password_sha256><roles><role>log_reader</role></roles></user>\
                 <user><name>ops</name><password_sha256>{hash}</password_sha256><roles><role>sys_ops</role></roles></user>\
               </users>\
             </coordinator>"
        ))
        .unwrap();

        use coordinator::SelectAccess;
        // Anonymous mode allows access.
        assert!(Users::default().table_allowed("default", "system", "query_log"));
        // Admin, <system>true</system>, and explicit <select><table>system.query_log</table></select> are allowed.
        assert!(users.table_allowed("admin", "system", "query_log"));
        assert!(users.table_allowed("ops", "system", "query_log"));
        assert!(users.table_allowed("auditor", "system", "query_log"));
        // Ordinary users without explicit grant are denied, while public system tables remain readable.
        assert!(!users.table_allowed("plain", "system", "query_log"));
        assert!(users.table_allowed("plain", "system", "table_catalog"));

        // Prometheus /metrics auth helper allows admin or <system>true</system> only.
        assert!(users.has_admin_or_system("admin"));
        assert!(users.has_admin_or_system("ops"));
        assert!(!users.has_admin_or_system("auditor"));
        assert!(!users.has_admin_or_system("plain"));
        assert!(!users.has_admin_or_system("nonexistent"));
    }

    #[test]
    fn backup_and_restore_privileges_enforce_table_db_and_wildcard_grants() {
        let hash = "b".repeat(64);
        let users = parse_text(&format!(
            "<coordinator>\
               <roles>\
                 <role>\
                   <name>backup_scoped</name>\
                   <backup><table>analytics.*</table><table>default.events</table></backup>\
                   <restore><table>staging.*</table></restore>\
                 </role>\
                 <role>\
                   <name>backup_all</name>\
                   <backup>true</backup>\
                   <restore>false</restore>\
                 </role>\
               </roles>\
               <users>\
                 <user><name>scoped</name><password_sha256>{hash}</password_sha256><roles><role>backup_scoped</role></roles></user>\
                 <user><name>global</name><password_sha256>{hash}</password_sha256><roles><role>backup_all</role></roles></user>\
               </users>\
             </coordinator>"
        ))
        .unwrap();

        use coordinator::SelectAccess;
        assert!(users.statement_allowed("scoped", Privilege::Backup, "analytics", "sales"));
        assert!(users.statement_allowed("scoped", Privilege::Backup, "analytics", "*"));
        assert!(users.statement_allowed("scoped", Privilege::Backup, "default", "events"));
        assert!(!users.statement_allowed("scoped", Privilege::Backup, "default", "other"));
        assert!(!users.statement_allowed("scoped", Privilege::Backup, "*", "*"));

        assert!(users.statement_allowed("scoped", Privilege::Restore, "staging", "sales"));
        assert!(!users.statement_allowed("scoped", Privilege::Restore, "analytics", "sales"));

        assert!(users.statement_allowed("global", Privilege::Backup, "*", "*"));
        assert!(!users.statement_allowed("global", Privilege::Restore, "default", "events"));
    }

    #[test]
    fn alter_access_tags_and_static_access_layer_conversion() {
        let hash = format!("{:x}", Sha256::digest(b"s3cret"));
        let users = parse_text(&format!(
            "<coordinator>\
               <roles>\
                 <role>\
                   <name>maintainer</name>\
                   <alter><table>analytics.*</table></alter>\
                   <access>true</access>\
                   <execute><procedure>analytics.sp_run</procedure></execute>\
                 </role>\
               </roles>\
               <users>\
                 <user><name>ops</name><password_sha256>{hash}</password_sha256><roles><role>maintainer</role></roles></user>\
               </users>\
             </coordinator>"
        ))
        .unwrap();

        let store = coordinator::AccessStore::new_in_memory();
        store.install_static_layer(users.into_static_access_layer());
        assert!(!store.is_anonymous_mode());
        assert!(store.authenticate("ops", "s3cret").is_ok());
        assert!(coordinator::SelectAccess::statement_allowed(
            store.as_ref(),
            "ops",
            Privilege::Alter,
            "analytics",
            "events"
        ));
        assert!(coordinator::SelectAccess::access_allowed(
            store.as_ref(),
            "ops",
            &coordinator::ActiveRoleSet::All
        ));
        assert!(coordinator::SelectAccess::procedure_allowed_with_roles(
            store.as_ref(),
            "ops",
            &coordinator::ActiveRoleSet::All,
            Privilege::Execute,
            "analytics",
            "sp_run"
        ));

        // Legacy <change> tag is rejected in favor of <alter>.
        let legacy = parse_text(&format!(
            "<coordinator>\
               <roles><role><name>r</name><change><table>*.*</table></change></role></roles>\
               <users><user><name>u</name><password_sha256>{hash}</password_sha256></user></users>\
             </coordinator>"
        ))
        .unwrap_err();
        assert_eq!(legacy.error_code(), ErrorCode::ConfigurationError);
    }
}
