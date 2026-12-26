/*!
 * Salted `Argon2id` password hashing, PHC hash validation, and constant-time credential
 * verification (`Argon2id` for SQL users, `SHA-256` for static `users.xml` overlay users).
 */

use std::sync::OnceLock;

use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{Argon2, Params};
use coordinator_types::{Error, ErrorCode, Result};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::access::model::PasswordCredential;

/** Dummy 32-byte digest used for constant-time SHA-256 fallback verification. */
const DUMMY_SHA256: [u8; 32] = [0u8; 32];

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
 * Validate that `phc` is a well-formed `Argon2id` PHC string with valid salt, digest, and
 * parameters (accepted by `CREATE USER ... WITH PASSWORD HASH '...'` and `ALTER USER`).
 *
 * # Errors
 *
 * - `INVALID_ACCESS_OPERATION` - `phc` is empty, malformed, uses an algorithm other than
 *   `argon2id`, misses a salt or hash output, or specifies invalid Argon2 parameters.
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
    if parsed.salt.is_none() || parsed.hash.is_none() {
        return Err(Error::new(
            ErrorCode::InvalidAccessOperation,
            "Invalid Argon2id password hash: salt and hash components are required",
        ));
    }
    Params::try_from(&parsed).map_err(|_| {
        Error::new(
            ErrorCode::InvalidAccessOperation,
            "Invalid Argon2id password hash parameters",
        )
    })?;
    Ok(())
}

/**
 * Verify `plaintext` against `credential` in constant time.
 *
 * For [`PasswordCredential::None`], performs a dummy verification matching the active
 * verifier cost (`use_argon2_dummy`) and always returns `false`.
 */
pub fn verify_password(
    credential: &PasswordCredential,
    plaintext: &str,
    use_argon2_dummy: bool,
) -> bool {
    match credential {
        PasswordCredential::Argon2id(phc) => match PasswordHash::new(phc) {
            Ok(parsed) => Argon2::default()
                .verify_password(plaintext.as_bytes(), &parsed)
                .is_ok(),
            Err(_) => {
                dummy_verify(plaintext, true);
                false
            }
        },
        PasswordCredential::Sha256(expected) => {
            let actual = Sha256::digest(plaintext.as_bytes());
            bool::from(expected.as_slice().ct_eq(actual.as_slice()))
        }
        PasswordCredential::None => {
            dummy_verify(plaintext, use_argon2_dummy);
            false
        }
    }
}

/**
 * Execute a dummy password check with the same cost profile as a real account so unknown
 * usernames do not return significantly faster than wrong passwords.
 */
pub(crate) fn dummy_verify(plaintext: &str, use_argon2: bool) {
    if use_argon2 {
        if let Ok(parsed) = PasswordHash::new(dummy_argon2id_phc()) {
            let _ = Argon2::default().verify_password(plaintext.as_bytes(), &parsed);
        }
    } else {
        let actual = Sha256::digest(plaintext.as_bytes());
        let _ = DUMMY_SHA256.as_slice().ct_eq(actual.as_slice());
    }
}
