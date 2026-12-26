/*!
 * Wave 1 SQL RBAC domain model, cryptography, privilege evaluator, and durable store.
 *
 * # Architecture
 *
 * - [`model`]: Canonical serializable RBAC state (`SqlAccessState`, `StaticAccessLayer`,
 *   `AccessMutation`, `UserRecord`, `RoleRecord`, `GrantTarget`, `PasswordCredential`,
 *   `AccountStatus`, `AuthMode`).
 * - [`password`]: Salted `Argon2id` password hashing, PHC hash validation, constant-time
 *   `Argon2id` and `SHA-256` verification, and dummy verification against user-enumeration
 *   timing oracles.
 * - [`eval`]: Immutable merged [`AccessSnapshot`] (`StaticAccessLayer + SqlAccessState`),
 *   BFS role-hierarchy cycle detection and transitive expansion, anti-lockout invariant
 *   enforcement, privilege and grant/admin-option evaluation, and canonical `SHOW CREATE` /
 *   `SHOW GRANTS` rendering.
 * - [`store`]: Process-shared [`AccessStore`] backed by atomic CRC32C-checked
 *   `access/access.bin` persistence on [`coordinator_files::FileStore`] with a lock-free
 *   read snapshot path and serialized mutation writes.
 */

pub mod eval;
pub mod model;
pub mod password;
pub mod store;

pub use eval::{AccessSnapshot, apply_mutation_to_state, now_utc_ms};
pub use model::{
    AccessMutation, AccessSourceKind, AccountStatus, AuthMode, GrantKey, GrantTarget, GranteeKind,
    PasswordCredential, RESERVED_NODE_USER, RoleGrantKey, RoleRecord, SqlAccessState,
    StaticAccessLayer, UserRecord,
};
pub use password::{hash_password, validate_argon2id_hash, verify_password};
pub use store::{AccessStore, format_valid_until, parse_valid_until};
