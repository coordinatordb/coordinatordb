/*!
 * HTTP and native users read once at server startup.
 * The file contains names, SHA-256 password hashes, legacy SELECT allow-lists,
 * named roles, and per-privilege object grants.
 */

use crate::CliResult;
use crate::config::HttpConfig;
use coordinator::{Error, ErrorCode, Privilege};
use roxmltree::{Document, Node};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::io::ErrorKind;
use std::path::Path;
use subtle::ConstantTimeEq;

/** The dummy hash used to verify an unknown user's password without an early exit. */
const UNKNOWN_USER_HASH: [u8; 32] = [0; 32];

/** Shared usernames, parsed SHA-256 hashes, and SELECT grants. */
#[derive(Debug, Default, Clone)]
pub(crate) struct Users {
    hashes: BTreeMap<String, [u8; 32]>,
    grants: BTreeMap<String, Grants>,
    roles: BTreeMap<String, Role>,
    user_roles: BTreeMap<String, std::collections::BTreeSet<String>>,
}

#[derive(Debug, Default, Clone)]
struct Role {
    privileges: BTreeMap<Privilege, Grants>,
}

#[derive(Debug, Default, Clone)]
struct Grants {
    tables: Option<std::collections::BTreeSet<(String, String)>>,
    dictionaries: Option<std::collections::BTreeSet<(String, String)>>,
    all: bool,
}

impl Grants {
    fn allows(&self, database: &str, object: &str, dictionary: bool) -> bool {
        self.all
            || self
                .object_set(dictionary)
                .as_ref()
                .is_some_and(|objects| Self::contains(objects, database, object))
    }

    fn is_restricted(&self) -> bool {
        !self.all && (self.tables.is_some() || self.dictionaries.is_some())
    }

    fn object_set(
        &self,
        dictionary: bool,
    ) -> &Option<std::collections::BTreeSet<(String, String)>> {
        if dictionary {
            &self.dictionaries
        } else {
            &self.tables
        }
    }

    fn contains(
        objects: &std::collections::BTreeSet<(String, String)>,
        database: &str,
        object: &str,
    ) -> bool {
        objects.contains(&(database.to_string(), object.to_string()))
    }
}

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

    /** Resolve a privilege through every assigned role; an assigned empty role set denies it. */
    fn role_allows(
        &self,
        user: &str,
        privilege: Privilege,
        database: &str,
        object: &str,
        dictionary: bool,
    ) -> bool {
        let Some(assigned) = self.user_roles.get(user) else {
            let Some(grants) = self.grants.get(user) else {
                return false;
            };
            if grants.is_restricted() {
                // A user configured with a legacy <select> allow-list and no <roles>
                // is read-only and cannot perform writes, DDL, or admin statements.
                return privilege == Privilege::Select
                    && grants.allows(database, object, dictionary);
            }
            // A configured user with neither <roles> nor <select> restrictions has full access.
            return true;
        };
        (privilege == Privilege::Select
            && self.grants.get(user).is_some_and(|grants| {
                grants.object_set(dictionary).is_some()
                    && grants.allows(database, object, dictionary)
            }))
            || assigned.iter().any(|name| {
                self.roles.get(name).is_some_and(|role| {
                    role.privileges
                        .get(&privilege)
                        .is_some_and(|grants| grants.allows(database, object, dictionary))
                })
            })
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
fn is_private_system_table(object: &str) -> bool {
    object == "client_history"
}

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
 * Read the users selected by the server configuration.
 * A missing implicit `users.xml` means an empty set; an explicit file is required.
 *
 * # Errors
 *
 * Returns `IO_ERROR` for read failures and `CONFIGURATION_ERROR` for XML schema violations.
 */
pub(crate) fn load(config: &HttpConfig) -> CliResult<Users> {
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

/** Parse strict user XML; `path` provides the file name and position in diagnostics. */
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
    let mut users = None;
    let mut roles = None;
    for section in sections {
        let slot = match section.tag_name().name() {
            "users" => &mut users,
            "roles" => &mut roles,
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
                "expected exactly one <users>".to_string()
            } else {
                "<roles> is repeated".to_string()
            };
            return Err(file.invalid(section, format_args!("{message}")));
        }
    }
    let users =
        users.ok_or_else(|| file.invalid(root, format_args!("expected exactly one <users>")))?;
    file.no_attributes(users)?;
    if let Some(roles) = roles {
        file.no_attributes(roles)?;
    }

    let roles = match roles {
        Some(roles) => parse_roles(&file, roles)?,
        None => BTreeMap::new(),
    };
    let mut hashes = BTreeMap::new();
    let mut grants_by_user = BTreeMap::new();
    let mut user_roles = BTreeMap::new();
    for user in file.elements(users)? {
        let username = user.tag_name().name();
        if hashes.contains_key(username) {
            return Err(file.invalid(user, format_args!("user {username} is repeated")));
        }
        file.no_attributes(user)?;
        let options = file.elements(user)?;
        if let Some(invalid) = options.iter().find(|option| {
            !matches!(
                option.tag_name().name(),
                "password_sha256_hex" | "select" | "roles"
            )
        }) {
            return Err(file.invalid(
                *invalid,
                format_args!(
                    "expected <password_sha256_hex> inside <{username}>, not <{}>",
                    invalid.tag_name().name()
                ),
            ));
        }
        let passwords: Vec<_> = options
            .iter()
            .filter(|option| option.tag_name().name() == "password_sha256_hex")
            .collect();
        let selects: Vec<_> = options
            .iter()
            .filter(|option| option.tag_name().name() == "select")
            .collect();
        let assigned: Vec<_> = options
            .iter()
            .filter(|option| option.tag_name().name() == "roles")
            .collect();
        if passwords.len() != 1
            || selects.len() > 1
            || assigned.len() > 1
            || passwords.len() + selects.len() + assigned.len() != options.len()
        {
            return Err(file.invalid(
                user,
                format_args!("user {username} must contain exactly one <password_sha256_hex>, at most one <select>, and at most one <roles>"),
            ));
        }
        let password = passwords[0];
        let value = file.value(*password)?;
        if value.len() != 64
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(file.invalid(
                *password,
                format_args!(
                    "<password_sha256_hex> must contain exactly 64 lowercase hexadecimal characters"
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
            *byte =
                (digit(value.as_bytes()[index * 2]) << 4) | digit(value.as_bytes()[index * 2 + 1]);
        }
        hashes.insert(username.to_owned(), hash);
        let grants = match selects.first() {
            Some(select) => parse_select(&file, select, username)?,
            None => Grants::default(),
        };
        grants_by_user.insert(username.to_owned(), grants);
        if let Some(assigned) = assigned.first() {
            let names = parse_user_roles(&file, assigned, username, &roles)?;
            user_roles.insert(username.to_owned(), names);
        }
    }
    Ok(Users {
        hashes,
        grants: grants_by_user,
        roles,
        user_roles,
    })
}

/** Read named roles and their object privileges. */
fn parse_roles(file: &File<'_, '_>, roles: Node<'_, '_>) -> CliResult<BTreeMap<String, Role>> {
    let mut result = BTreeMap::new();
    for role in file.elements(roles)? {
        let name = role.tag_name().name().to_string();
        if result.contains_key(&name) {
            return Err(file.invalid(role, format_args!("role {name} is repeated")));
        }
        file.no_attributes(role)?;
        let mut privileges = BTreeMap::new();
        for grant in file.elements(role)? {
            let privilege = match grant.tag_name().name() {
                "select" => Privilege::Select,
                "insert" => Privilege::Insert,
                "update" => Privilege::Update,
                "delete" => Privilege::Delete,
                "create" => Privilege::Create,
                "drop" => Privilege::Drop,
                "change" => Privilege::Change,
                "optimize" => Privilege::Optimize,
                "system" => Privilege::System,
                _ => {
                    return Err(file.invalid(
                        grant,
                        format_args!(
                            "unknown privilege <{}> in role {name}",
                            grant.tag_name().name()
                        ),
                    ));
                }
            };
            let grants = parse_role_grants(file, &grant, privilege, &name)?;
            if privileges.insert(privilege, grants).is_some() {
                return Err(file.invalid(
                    grant,
                    format_args!(
                        "privilege {} is repeated in role {name}",
                        privilege.as_str()
                    ),
                ));
            }
        }
        result.insert(name, Role { privileges });
    }
    Ok(result)
}

/** Read one privilege's table list, including the optional `*.*` wildcard. */
fn parse_role_grants(
    file: &File<'_, '_>,
    grant: &Node<'_, '_>,
    privilege: Privilege,
    role: &str,
) -> CliResult<Grants> {
    if privilege == Privilege::Select {
        return parse_select(file, grant, role);
    }
    file.no_attributes(*grant)?;
    let mut grants = Grants {
        tables: Some(std::collections::BTreeSet::new()),
        dictionaries: None,
        all: false,
    };
    for object in file.elements(*grant)? {
        if object.tag_name().name() != "table" {
            return Err(file.invalid(object, format_args!("expected <table> in role {role}")));
        }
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
        if database == "*" && name == "*" {
            grants.all = true;
        } else {
            grants
                .tables
                .as_mut()
                .expect("initialized")
                .insert((database.to_string(), name.to_string()));
        }
    }
    Ok(grants)
}

/** Resolve one user's role names, rejecting unknown and repeated assignments. */
fn parse_user_roles(
    file: &File<'_, '_>,
    assigned: &Node<'_, '_>,
    username: &str,
    roles: &BTreeMap<String, Role>,
) -> CliResult<std::collections::BTreeSet<String>> {
    file.no_attributes(*assigned)?;
    let mut result = std::collections::BTreeSet::new();
    for role in file.elements(*assigned)? {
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

/** Read one user's optional SELECT allow-list. */
fn parse_select(file: &File<'_, '_>, select: &Node<'_, '_>, username: &str) -> CliResult<Grants> {
    file.no_attributes(*select)?;
    let mut grants = Grants {
        tables: Some(std::collections::BTreeSet::new()),
        dictionaries: Some(std::collections::BTreeSet::new()),
        all: false,
    };
    for object in file.elements(*select)? {
        let kind = object.tag_name().name();
        let qualified = file.value(object)?;
        let Some((database, name)) = qualified.rsplit_once('.') else {
            return Err(file.invalid(
                object,
                format_args!("user {username} has an unqualified object in <select>"),
            ));
        };
        if database.is_empty() || name.is_empty() {
            return Err(file.invalid(object, format_args!("empty database or object name")));
        }
        if database == "*" && name == "*" {
            grants.all = true;
            continue;
        }
        let target = (database.to_string(), name.to_string());
        match kind {
            "table" => {
                grants.tables.as_mut().expect("initialized").insert(target);
            }
            "dictionary" => {
                grants
                    .dictionaries
                    .as_mut()
                    .expect("initialized")
                    .insert(target);
            }
            _ => {
                return Err(file.invalid(
                    object,
                    format_args!("expected <table> or <dictionary> in <select>"),
                ));
            }
        }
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
    fn users_verify_passwords_and_unknown_names() {
        let hash = format!("{:x}", Sha256::digest(b"secret"));
        let users = parse_text(&format!(
            "<coordinator><users><alice><password_sha256_hex>{hash}</password_sha256_hex>\
             </alice></users></coordinator>"
        ))
        .unwrap();
        assert!(!users.is_empty());
        assert!(users.verify("alice", "secret"));
        assert!(!users.verify("alice", "wrong"));
        assert!(!users.verify("unknown", "secret"));
        assert!(users.authenticate("alice", "secret").is_ok());
        assert_eq!(
            users
                .authenticate("alice", "wrong")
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
    fn select_grants_keep_the_system_catalog_available() {
        let users = parse_text(
            "<coordinator><users><alice><password_sha256_hex>aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa</password_sha256_hex><select><table>default.public</table><dictionary>default.allowed_dictionary</dictionary></select></alice></users></coordinator>",
        )
        .unwrap();
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "alice",
            "system",
            "table_catalog"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users, "alice", "default", "public"
        ));
        assert!(!coordinator::SelectAccess::table_allowed(
            &users, "alice", "default", "secret"
        ));
        assert!(coordinator::SelectAccess::dictionary_allowed(
            &users,
            "alice",
            "default",
            "allowed_dictionary"
        ));
        assert!(!coordinator::SelectAccess::dictionary_allowed(
            &users,
            "alice",
            "default",
            "blocked_dictionary"
        ));
        // Legacy <select>-scoped users must not inherit write, DDL, or admin privileges,
        // nor read other users' private system tables.
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Insert,
            "default",
            "public"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::Drop,
            "default",
            "public"
        ));
        assert!(!coordinator::SelectAccess::statement_allowed(
            &users,
            "alice",
            Privilege::System,
            "default",
            "*"
        ));
        assert!(!coordinator::SelectAccess::table_allowed(
            &users,
            "alice",
            "system",
            "client_history"
        ));
        assert!(coordinator::SelectAccess::table_allowed(
            &users,
            "alice",
            "system",
            "client_connections"
        ));
    }

    #[test]
    fn roles_restrict_each_privilege_independently() {
        let hash = "a".repeat(64);
        let users = parse_text(&format!(
            "<coordinator><roles><reader><select><table>default.public</table></select></reader><writer><select><table>*.*</table></select><insert><table>default.public</table></insert></writer></roles><users><alice><password_sha256_hex>{hash}</password_sha256_hex><roles><role>reader</role></roles></alice><bob><password_sha256_hex>{hash}</password_sha256_hex><roles><role>writer</role></roles></bob></users></coordinator>"
        ))
        .unwrap();
        assert!(coordinator::SelectAccess::table_allowed(
            &users, "alice", "default", "public"
        ));
        assert!(!coordinator::SelectAccess::table_allowed(
            &users, "alice", "default", "secret"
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
    }

    #[test]
    fn user_xml_is_strict() {
        let hash = "a".repeat(64);
        let user = format!("<alice><password_sha256_hex>{hash}</password_sha256_hex></alice>");
        let duplicate = format!("<coordinator><users>{user}{user}</users></coordinator>");
        for (text, expected) in [
            ("<server/>", "root element must be <coordinator>"),
            ("<coordinator/>", "expected exactly one <users>"),
            (
                "<coordinator><users/><users/></coordinator>",
                "expected exactly one <users>",
            ),
            (duplicate.as_str(), "user alice is repeated"),
            (
                "<coordinator><users><alice/></users></coordinator>",
                "user alice must contain exactly one <password_sha256_hex>",
            ),
            (
                "<coordinator><users><alice><password>secret</password></alice></users></coordinator>",
                "expected <password_sha256_hex> inside <alice>",
            ),
            (
                "<coordinator><users><alice><password_sha256_hex>ABC</password_sha256_hex></alice></users></coordinator>",
                "must contain exactly 64 lowercase hexadecimal characters",
            ),
            (
                "<coordinator><users><alice><password_sha256_hex>gg</password_sha256_hex></alice></users></coordinator>",
                "must contain exactly 64 lowercase hexadecimal characters",
            ),
        ] {
            let error = parse_text(text).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::ConfigurationError);
            assert!(error.message().contains(expected), "{error}");
        }
    }

    #[test]
    fn only_an_implicit_missing_file_allows_anonymous_access() {
        let mut config = HttpConfig {
            users_file: Some("/nonexistent/coordinator/users.xml".into()),
            ..HttpConfig::default()
        };
        assert!(load(&config).unwrap().is_empty());
        config.users_file_explicit = true;
        let error = load(&config).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
        assert!(error.message().contains("cannot read"), "{error}");
    }
}
