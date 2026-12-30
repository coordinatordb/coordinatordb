/*!
 * Salted `Argon2id` password hashing, PHC hash validation, and constant-time credential
 * verification for SQL RBAC user accounts.
 */

use std::sync::OnceLock;

use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{Argon2, Params, Version};
use coordinator_types::{Error, ErrorCode, Result};

use crate::access::model::PasswordCredential;

/**
 * Upper bounds on user-supplied Argon2id PHC cost parameters (`WITH PASSWORD HASH`).
 *
 * These remain well above OWASP recommendations while preventing an unprivileged
 * `ALTER USER CURRENT_USER WITH PASSWORD HASH ...` from planting a multi-gigabyte or
 * multi-million-iteration hash that OOM-kills or stalls authentication threads on login.
 */
const MAX_ARGON2_MEMORY_KIB: u32 = 256 * 1024;
const MAX_ARGON2_TIME_COST: u32 = 32;
const MAX_ARGON2_PARALLELISM: u32 = 16;

/** Lazily initialized dummy Argon2id PHC hash to eliminate user-enumeration timing oracles. */
static DUMMY_ARGON2ID_PHC: OnceLock<String> = OnceLock::new();

fn dummy_argon2id_phc() -> &'static str {
    DUMMY_ARGON2ID_PHC.get_or_init(|| {
        let salt = SaltString::generate(&mut OsRng);
        Argon2::default()
            .hash_password(b"coordinator-dummy-credential", &salt)
            .expect("default Argon2id parameters always hash")
            .to_string()
    })
}

/**
 * Hash a plaintext password with salted `Argon2id` (`v=19, m=19456 KiB, t=2, p=1`, random
 * 16-byte salt) and return its standard PHC string.
 *
 * # Errors
 *
 * - `INVALID_ACCESS_OPERATION` - `plaintext` is empty or hashing fails unexpectedly.
 *
 * # Examples
 *
 * ```ignore
 * let hash = hash_password("s3cr3t-pass")?;
 * assert!(hash.starts_with("$argon2id$"));
 * ```
 */
pub fn hash_password(plaintext: &str) -> Result<String> {
    if plaintext.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "Password cannot be empty",
        ));
    }
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default()
        .hash_password(plaintext.as_bytes(), &salt)
        .map_err(|err| {
            Error::new(
                ErrorCode::InvalidAccessOperation,
                format!("Failed to hash password: {err}"),
            )
        })?;
    Ok(hash.to_string())
}

/**
 * Validate that `phc` is a well-formed `Argon2id` PHC string with valid version, salt,
 * digest, and bounded cost parameters (accepted by `CREATE USER ... WITH PASSWORD HASH '...'`
 * and `ALTER USER`).
 *
 * # Errors
 *
 * - `INVALID_ACCESS_OPERATION` - `phc` is empty, malformed, uses an algorithm other than
 *   `argon2id`, uses an unsupported version, misses a salt or hash output, or specifies
 *   invalid or excessive Argon2 cost parameters.
 */
pub fn validate_argon2id_hash(phc: &str) -> Result<()> {
    let parsed = PasswordHash::new(phc).map_err(|_| {
        Error::new(
            ErrorCode::InvalidAccessOperation,
            "Invalid Argon2id password hash: expected PHC string starting with '$argon2id$'",
        )
    })?;
    if parsed.algorithm.as_str() != "argon2id" {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!(
                "Unsupported password hash algorithm '{}'; only 'argon2id' is allowed",
                parsed.algorithm.as_str()
            ),
        ));
    }
    if let Some(version) = parsed.version {
        Version::try_from(version).map_err(|_| {
            Error::new(
                ErrorCode::InvalidAccessOperation,
                format!("Unsupported Argon2id version '{version}'"),
            )
        })?;
    }
    if parsed.salt.is_none() || parsed.hash.is_none() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "Invalid Argon2id password hash: salt and hash components are required",
        ));
    }
    let params = Params::try_from(&parsed).map_err(|_| {
        Error::new(
            ErrorCode::InvalidAccessOperation,
            "Invalid Argon2id password hash parameters",
        )
    })?;
    if params.m_cost() > MAX_ARGON2_MEMORY_KIB {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!(
                "Argon2id memory cost {} KiB exceeds maximum allowed {} KiB",
                params.m_cost(),
                MAX_ARGON2_MEMORY_KIB
            ),
        ));
    }
    if params.t_cost() > MAX_ARGON2_TIME_COST {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!(
                "Argon2id time cost {} exceeds maximum allowed {}",
                params.t_cost(),
                MAX_ARGON2_TIME_COST
            ),
        ));
    }
    if params.p_cost() > MAX_ARGON2_PARALLELISM {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            format!(
                "Argon2id parallelism {} exceeds maximum allowed {}",
                params.p_cost(),
                MAX_ARGON2_PARALLELISM
            ),
        ));
    }
    Ok(())
}

/**
 * Verify `plaintext` against `credential` in constant time.
 *
 * For [`PasswordCredential::None`] or any hash failing [`validate_argon2id_hash`], performs
 * a dummy `Argon2id` verification and always returns `false`.
 */
pub fn verify_password(credential: &PasswordCredential, plaintext: &str) -> bool {
    match credential {
        PasswordCredential::Argon2id(phc) => {
            if validate_argon2id_hash(phc).is_err() {
                dummy_verify(plaintext);
                return false;
            }
            match PasswordHash::new(phc) {
                Ok(parsed) => Argon2::default()
                    .verify_password(plaintext.as_bytes(), &parsed)
                    .is_ok(),
                Err(_) => {
                    dummy_verify(plaintext);
                    false
                }
            }
        }
        PasswordCredential::None => {
            dummy_verify(plaintext);
            false
        }
    }
}

/**
 * Execute a dummy `Argon2id` password check with the same cost profile as a real account so
 * unknown usernames do not return significantly faster than wrong passwords.
 */
pub(crate) fn dummy_verify(plaintext: &str) {
    if let Ok(parsed) = PasswordHash::new(dummy_argon2id_phc()) {
        let _ = Argon2::default().verify_password(plaintext.as_bytes(), &parsed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excessive_cost_and_bad_version_hashes_are_rejected_without_executing() {
        for bad in [
            "$argon2id$v=99$m=19456,t=2,p=1$c2FsdHlzYWx0c2FsdA$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNo",
            "$argon2id$v=19$m=4194304,t=2,p=1$c2FsdHlzYWx0c2FsdA$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNo",
            "$argon2id$v=19$m=19456,t=1000000,p=1$c2FsdHlzYWx0c2FsdA$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNo",
            "$argon2id$v=19$m=19456,t=2,p=64$c2FsdHlzYWx0c2FsdA$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNo",
        ] {
            let err = validate_argon2id_hash(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InvalidAccessOperation, "{bad}");
            assert!(!verify_password(
                &PasswordCredential::Argon2id(bad.into()),
                "anything"
            ));
        }
    }
}
