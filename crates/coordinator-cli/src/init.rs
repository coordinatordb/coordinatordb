/*!
 * `coordinator-db init`: write the embedded starter `config.xml` and
 * `users.xml.example` files into the working directory or `--path DIRECTORY`.
 */

use crate::CliResult;
use coordinator::{Error, ErrorCode};
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

/** Default server configuration file name. */
pub(crate) const CONFIG_FILE: &str = "config.xml";

/** Example users and RBAC configuration file name. */
pub(crate) const USERS_EXAMPLE_FILE: &str = "users.xml.example";

/** Starter `config.xml` embedded from `templates/config.xml`. */
pub(crate) const SAMPLE_CONFIG: &str = include_str!("../templates/config.xml");

/** Starter `users.xml.example` embedded from `templates/users.xml.example`. */
pub(crate) const SAMPLE_USERS_EXAMPLE: &str = include_str!("../templates/users.xml.example");

/** Embedded configuration templates written by `coordinator-db init`. */
const TEMPLATES: &[(&str, &str)] = &[
    (CONFIG_FILE, SAMPLE_CONFIG),
    (USERS_EXAMPLE_FILE, SAMPLE_USERS_EXAMPLE),
];

/**
 * Write the embedded `config.xml` and `users.xml.example` templates and report
 * each written path to stdout.
 *
 * # Parameters
 *
 * * `directory` - target directory; `None` writes into the current directory.
 *   Missing directories are created recursively.
 * * `force` - when `true`, existing files are overwritten; when `false`, any
 *   existing target fails before any file is written.
 *
 * # Returns
 *
 * `Ok(true)` once both files are written.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - a target file already exists and `force` is `false`.
 * * `IO_ERROR` - the target directory cannot be created or a file cannot be
 *   inspected or written.
 *
 * # Examples
 *
 * ```text
 * $ coordinator-db init
 * Wrote config.xml
 * Wrote users.xml.example
 *
 * $ coordinator-db init --path /etc/coordinatordb --force
 * Wrote /etc/coordinatordb/config.xml
 * Wrote /etc/coordinatordb/users.xml.example
 * ```
 */
pub(crate) fn init(directory: Option<&Path>, force: bool) -> CliResult<bool> {
    let written = write_templates(directory, force)?;
    for path in written {
        println!("Wrote {}", path.display());
    }
    Ok(true)
}

/**
 * Write all embedded starter templates into `directory` (or the current directory
 * when `None`) and return the paths written.
 *
 * When `force` is `false`, every target is checked before any write begins, and
 * creation uses `create_new` so a concurrent file is never overwritten silently.
 * If a later file fails to write in non-force mode, files created earlier in the
 * same call are removed on a best-effort basis.
 */
fn write_templates(directory: Option<&Path>, force: bool) -> CliResult<Vec<PathBuf>> {
    if let Some(dir) = directory {
        fs::create_dir_all(dir).map_err(|error| {
            Error::from(error).with_context(format!("cannot create {}", dir.display()))
        })?;
    }

    let targets: Vec<(PathBuf, &str)> = TEMPLATES
        .iter()
        .map(|&(name, contents)| {
            let path = match directory {
                Some(dir) => dir.join(name),
                None => PathBuf::from(name),
            };
            (path, contents)
        })
        .collect();

    if !force {
        for (path, _) in &targets {
            let exists = path.try_exists().map_err(|error| {
                Error::from(error).with_context(format!("cannot access {}", path.display()))
            })?;
            if exists {
                return Err(already_exists(path));
            }
        }
    }

    let mut written = Vec::with_capacity(targets.len());
    for (path, contents) in targets {
        let result = write_template(&path, contents, force);
        if let Err(error) = result {
            if !force {
                for created in &written {
                    let _ = fs::remove_file(created);
                }
            }
            return Err(error);
        }
        written.push(path);
    }
    Ok(written)
}

fn write_template(path: &Path, contents: &str, force: bool) -> CliResult<()> {
    if force {
        fs::write(path, contents).map_err(|error| {
            Error::from(error).with_context(format!("cannot write {}", path.display()))
        })?;
        return Ok(());
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| {
            if error.kind() == ErrorKind::AlreadyExists {
                already_exists(path)
            } else {
                Error::from(error).with_context(format!("cannot write {}", path.display()))
            }
        })?;
    file.write_all(contents.as_bytes()).map_err(|error| {
        let _ = fs::remove_file(path);
        Error::from(error).with_context(format!("cannot write {}", path.display()))
    })?;
    Ok(())
}

fn already_exists(path: &Path) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!(
            "{} already exists (pass --force to overwrite)",
            path.display()
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SecurityConfig;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn temp_dir(label: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "coordinator-init-test-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn writes_embedded_templates_into_new_nested_directory() {
        let root = temp_dir("nested");
        let target = root.join("nested").join("cfg");

        let written = write_templates(Some(&target), false).unwrap();
        assert_eq!(
            written,
            vec![target.join(CONFIG_FILE), target.join(USERS_EXAMPLE_FILE)]
        );
        assert_eq!(
            fs::read_to_string(target.join(CONFIG_FILE)).unwrap(),
            SAMPLE_CONFIG
        );
        assert_eq!(
            fs::read_to_string(target.join(USERS_EXAMPLE_FILE)).unwrap(),
            SAMPLE_USERS_EXAMPLE
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn refuses_to_overwrite_existing_files_without_force_and_leaves_no_partial_write() {
        let dir = temp_dir("no-overwrite");
        let users_path = dir.join(USERS_EXAMPLE_FILE);
        fs::write(&users_path, "custom users").unwrap();

        let error = write_templates(Some(&dir), false).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InvalidArgument);
        assert!(error.message().contains(USERS_EXAMPLE_FILE), "{error}");
        assert!(error.message().contains("--force"), "{error}");
        assert!(
            !dir.join(CONFIG_FILE).exists(),
            "config.xml must not be created when users.xml.example already exists"
        );
        assert_eq!(fs::read_to_string(&users_path).unwrap(), "custom users");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn force_overwrites_existing_files() {
        let dir = temp_dir("force");
        fs::write(dir.join(CONFIG_FILE), "old config").unwrap();
        fs::write(dir.join(USERS_EXAMPLE_FILE), "old users").unwrap();

        write_templates(Some(&dir), true).unwrap();
        assert_eq!(
            fs::read_to_string(dir.join(CONFIG_FILE)).unwrap(),
            SAMPLE_CONFIG
        );
        assert_eq!(
            fs::read_to_string(dir.join(USERS_EXAMPLE_FILE)).unwrap(),
            SAMPLE_USERS_EXAMPLE
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn embedded_users_example_is_valid_xml_and_parses_with_real_hash() {
        roxmltree::Document::parse(SAMPLE_USERS_EXAMPLE).unwrap();
        let dir = temp_dir("users-example");
        let users_path = dir.join("users.xml");
        let real_hash = "0".repeat(64);
        let replaced =
            SAMPLE_USERS_EXAMPLE.replace("replace_with_64_lowercase_hex_characters", &real_hash);
        assert_ne!(replaced, SAMPLE_USERS_EXAMPLE);
        fs::write(&users_path, replaced).unwrap();

        let security = SecurityConfig {
            users_file: Some(users_path),
            users_file_explicit: true,
            ..SecurityConfig::default()
        };
        let users = crate::users::load(&security).unwrap();
        assert!(!users.is_empty());

        let _ = fs::remove_dir_all(&dir);
    }
}
