/*! Declarative local disks, volumes, and table storage policies. */

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use coordinator_types::{Error, ErrorCode, Result};

/** One named local disk root. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskConfig {
    /** Name used by lifecycle rules and introspection. */
    pub name: String,
    /** Filesystem root, resolved when the configuration is read. */
    pub path: PathBuf,
}

/** One named ordered list of disks. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeConfig {
    /** Name used by lifecycle move rules. */
    pub name: String,
    /** Candidate destination disks in tie-breaking order. */
    pub disks: Vec<String>,
}

/** Local storage configuration shared by every database opened by one engine. */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageConfig {
    /** Additional disks; the database directory is always the `default` disk. */
    pub disks: Vec<DiskConfig>,
    /** Volumes available to lifecycle move rules. */
    pub volumes: Vec<VolumeConfig>,
    /** Named policy to volume mappings. */
    pub policies: BTreeMap<String, String>,
    /** Policy used by tables without an explicit policy. */
    pub default_policy: String,
}

impl StorageConfig {
    /** Validate names and references, adding the implicit default volume and policy. */
    pub fn validate(&self) -> Result<()> {
        let mut names = std::collections::BTreeSet::from(["default".to_string()]);
        for disk in &self.disks {
            if disk.name.is_empty() || disk.path.as_os_str().is_empty() {
                return Err(config_error("disk names and paths must not be empty"));
            }
            if !names.insert(disk.name.clone()) {
                return Err(config_error(format!("disk {} is repeated", disk.name)));
            }
        }
        let mut volumes = BTreeSet::from(["default".to_string()]);
        for volume in &self.volumes {
            if volume.name.is_empty() || volume.disks.is_empty() {
                return Err(config_error(
                    "volume names and disk lists must not be empty",
                ));
            }
            if !volumes.insert(volume.name.clone()) {
                return Err(config_error(format!("volume {} is repeated", volume.name)));
            }
            for disk in &volume.disks {
                if !names.contains(disk) {
                    return Err(config_error(format!(
                        "volume {} references unknown disk {disk}",
                        volume.name
                    )));
                }
            }
        }
        let default_policy = if self.default_policy.is_empty() {
            "default"
        } else {
            &self.default_policy
        };
        if self.policies.contains_key("default")
            && self
                .policies
                .get("default")
                .is_some_and(|volume| volume != "default")
        {
            return Err(config_error(
                "the default policy must use the default volume",
            ));
        }
        if !self.policies.is_empty() || !self.default_policy.is_empty() {
            let volume = match self.policies.get(default_policy) {
                Some(volume) => volume.as_str(),
                None if default_policy == "default" => "default",
                None => {
                    return Err(config_error(format!(
                        "unknown default storage policy {default_policy}"
                    )));
                }
            };
            if volume != "default" && !volumes.contains(volume) {
                return Err(config_error(format!(
                    "default policy references unknown volume {volume}"
                )));
            }
        }
        for (policy, volume) in &self.policies {
            if volume != "default" && !volumes.contains(volume) {
                return Err(config_error(format!(
                    "policy {policy} references unknown volume {volume}"
                )));
            }
        }
        Ok(())
    }

    /** Volumes including the implicit default volume containing the default disk. */
    pub fn volumes(&self) -> BTreeMap<String, Vec<String>> {
        let mut volumes = BTreeMap::from([("default".to_string(), vec!["default".to_string()])]);
        for volume in &self.volumes {
            volumes.insert(volume.name.clone(), volume.disks.clone());
        }
        volumes
    }

    /** Policies including the implicit default policy and its configured volume alias. */
    pub fn policies(&self) -> BTreeMap<String, String> {
        let mut policies = BTreeMap::from([("default".to_string(), "default".to_string())]);
        policies.extend(self.policies.clone());
        if !self.default_policy.is_empty()
            && let Some(volume) = policies.get(&self.default_policy).cloned()
        {
            policies.insert("default".to_string(), volume);
        }
        policies
    }
}

/** Construct one configuration error with a stable cause code. */
fn config_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ConfigurationError, message.into())
}
