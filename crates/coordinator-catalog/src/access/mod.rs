/*!
 * SQL RBAC domain model, cryptography, privilege evaluator, Wave 2 isolation rules
 * (row policies, settings profiles, resource quotas), and durable store.
 *
 * # Architecture
 *
 * - [`model`]: Canonical serializable RBAC state (`SqlAccessState`, `AccessMutation`,
 *   `UserRecord`, `RoleRecord`, `GrantTarget`, `PasswordCredential`, `AccountStatus`,
 *   `AuthMode`, `SubjectFilter`, `RowPolicyRecord`, `SettingsProfileRecord`, `QuotaRecord`).
 * - [`password`]: Salted `Argon2id` password hashing, PHC hash validation, constant-time
 *   `Argon2id` verification, and dummy verification against user-enumeration timing oracles.
 * - [`eval`]: Immutable [`AccessSnapshot`] built from [`SqlAccessState`], BFS role-hierarchy
 *   cycle detection and transitive expansion, anti-lockout invariant enforcement, privilege
 *   and grant/admin-option evaluation, and canonical `SHOW CREATE` / `SHOW GRANTS` rendering.
 * - [`wave2`]: Row-policy evaluation (`row_policy_decision`), acyclic settings-profile
 *   inheritance and constraint merging (`effective_profile`), quota matching
 *   (`matching_quotas`), Wave 2 mutation validation/application, and `SHOW CREATE` rendering.
 * - [`store`]: Process-shared [`AccessStore`] backed by atomic CRC32C-checked
 *   `access/access.bin` persistence on [`coordinator_files::FileStore`] with a lock-free
 *   read snapshot path and serialized mutation writes.
 */

pub mod eval;
pub mod model;
pub mod password;
pub mod store;
pub mod wave2;

pub use eval::{AccessSnapshot, apply_mutation_to_state, now_utc_ms};
pub use model::{
    AccessMutation, AccountStatus, AuthMode, GrantKey, GrantTarget, GranteeKind,
    PasswordCredential, ProfileSettingEntry, ProfileSettingValue, QuotaInterval, QuotaIntervalMode,
    QuotaKeyType, QuotaLimits, QuotaRecord, RESERVED_NODE_USER, RoleGrantKey, RoleRecord,
    RowPolicyCommand, RowPolicyKey, RowPolicyMode, RowPolicyRecord, SettingWritability,
    SettingsProfileRecord, SqlAccessState, SubjectFilter, UserRecord,
};
pub use password::{hash_password, validate_argon2id_hash, verify_password};
pub use store::{AccessStore, format_valid_until, parse_valid_until};
pub use wave2::{
    EffectiveProfile, EffectiveSettingRule, format_profile_settings_summary,
    format_quota_intervals_summary, format_wave2_mutation_sql,
};
