/*! `<storage>` XML configuration type and parser for data paths, segments, recovery journal, disks, volumes, and policies. */

use super::{File, name, parse_size};
use crate::CliResult;
use coordinator_files::{DiskConfig, StorageConfig, VolumeConfig};
use roxmltree::Node;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/** Server storage paths, segment sizing, PITR journal, and named disks/volumes/policies. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageSection {
    /** Server data directory, resolved relative to this configuration file. */
    pub data_dir: Option<PathBuf>,
    /** Maximum byte size of each `<db>-data-N.cdb` segment file (default 1 GiB). */
    pub max_segment_size: u64,
    /** Optional directory for the physical PITR recovery journal; `None` disables it. */
    pub recovery_journal: Option<PathBuf>,
    /** Named local disks, volumes, and storage policies. */
    pub layout: StorageConfig,
}

impl Default for StorageSection {
    fn default() -> Self {
        Self {
            data_dir: None,
            max_segment_size: coordinator_files::DEFAULT_MAX_SEGMENT_SIZE,
            recovery_journal: None,
            layout: StorageConfig::default(),
        }
    }
}

impl<'a, 'input> File<'a, 'input> {
    /** Validate `<storage>` and build its [`StorageSection`]. */
    pub(super) fn storage(&self, section: Node<'a, 'input>) -> CliResult<StorageSection> {
        self.no_attributes(section)?;
        let mut config = StorageSection::default();
        let mut seen = BTreeSet::new();
        for child in self.elements(section)? {
            let key = child.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(child, format_args!("<{key}> is repeated")));
            }
            match key {
                "data_dir" => {
                    let value = self.value(child)?;
                    config.data_dir = Some(self.resolve_dir_path(value));
                }
                "max_segment_size" => {
                    let value = self.value(child)?;
                    config.max_segment_size = parse_size(value)
                        .filter(|size| *size >= coordinator_files::MIN_SEGMENT_SIZE)
                        .ok_or_else(|| {
                            self.invalid(
                                child,
                                format_args!(
                                    "<max_segment_size> must be at least {} bytes, not \"{value}\"",
                                    coordinator_files::MIN_SEGMENT_SIZE
                                ),
                            )
                        })?;
                }
                "recovery_journal" => {
                    let value = self.value(child)?;
                    config.recovery_journal = Some(self.resolve_dir_path(value));
                }
                "default_policy" => {
                    config.layout.default_policy = self.value(child)?.to_owned();
                }
                "disks" => self.parse_disks(child, &mut config.layout)?,
                "volumes" => self.parse_volumes(child, &mut config.layout)?,
                "policies" => self.parse_policies(child, &mut config.layout)?,
                _ => {
                    return Err(
                        self.invalid(child, format_args!("unknown setting <{key}> in <storage>"))
                    );
                }
            }
        }
        Ok(config)
    }

    fn resolve_dir_path(&self, value: &str) -> PathBuf {
        let directory = PathBuf::from(value);
        if directory.is_absolute() {
            directory
        } else {
            self.path.parent().unwrap_or(Path::new(".")).join(directory)
        }
    }

    fn parse_disks(&self, group: Node<'a, 'input>, layout: &mut StorageConfig) -> CliResult<()> {
        self.no_attributes(group)?;
        let mut names = BTreeSet::new();
        for disk in self.elements(group)? {
            if disk.tag_name().name() != "disk" {
                return Err(self.invalid(
                    disk,
                    format_args!("expected <disk> inside <disks>, not <{}>", name(disk)),
                ));
            }
            self.no_attributes(disk)?;
            let mut disk_name = None;
            let mut disk_path = None;
            for option in self.elements(disk)? {
                let key = option.tag_name().name();
                match key {
                    "name" => {
                        if disk_name.replace(self.value(option)?.to_owned()).is_some() {
                            return Err(self.invalid(option, format_args!("<name> is repeated")));
                        }
                    }
                    "path" => {
                        let value = self.value(option)?;
                        if disk_path.replace(self.resolve_dir_path(value)).is_some() {
                            return Err(self.invalid(option, format_args!("<path> is repeated")));
                        }
                    }
                    _ => {
                        return Err(
                            self.invalid(option, format_args!("unknown setting <{key}> in <disk>"))
                        );
                    }
                }
            }
            let disk_name = disk_name
                .ok_or_else(|| self.invalid(disk, format_args!("<disk> requires <name>")))?;
            let disk_path = disk_path
                .ok_or_else(|| self.invalid(disk, format_args!("<disk> requires <path>")))?;
            if !names.insert(disk_name.clone()) {
                return Err(self.invalid(disk, format_args!("disk {disk_name} is repeated")));
            }
            layout.disks.push(DiskConfig {
                name: disk_name,
                path: disk_path,
            });
        }
        Ok(())
    }

    fn parse_volumes(&self, group: Node<'a, 'input>, layout: &mut StorageConfig) -> CliResult<()> {
        self.no_attributes(group)?;
        let mut names = BTreeSet::new();
        for volume in self.elements(group)? {
            if volume.tag_name().name() != "volume" {
                return Err(self.invalid(
                    volume,
                    format_args!("expected <volume> inside <volumes>, not <{}>", name(volume)),
                ));
            }
            self.no_attributes(volume)?;
            let mut vol_name = None;
            let mut disks = Vec::new();
            for option in self.elements(volume)? {
                let key = option.tag_name().name();
                match key {
                    "name" => {
                        if vol_name.replace(self.value(option)?.to_owned()).is_some() {
                            return Err(self.invalid(option, format_args!("<name> is repeated")));
                        }
                    }
                    "disk" => {
                        disks.push(self.value(option)?.to_owned());
                    }
                    _ => {
                        return Err(self
                            .invalid(option, format_args!("unknown setting <{key}> in <volume>")));
                    }
                }
            }
            let vol_name = vol_name
                .ok_or_else(|| self.invalid(volume, format_args!("<volume> requires <name>")))?;
            if !names.insert(vol_name.clone()) {
                return Err(self.invalid(volume, format_args!("volume {vol_name} is repeated")));
            }
            layout.volumes.push(VolumeConfig {
                name: vol_name,
                disks,
            });
        }
        Ok(())
    }

    fn parse_policies(&self, group: Node<'a, 'input>, layout: &mut StorageConfig) -> CliResult<()> {
        self.no_attributes(group)?;
        for policy in self.elements(group)? {
            if policy.tag_name().name() != "policy" {
                return Err(self.invalid(
                    policy,
                    format_args!(
                        "expected <policy> inside <policies>, not <{}>",
                        name(policy)
                    ),
                ));
            }
            self.no_attributes(policy)?;
            let mut pol_name = None;
            let mut vol_name = None;
            for option in self.elements(policy)? {
                let key = option.tag_name().name();
                match key {
                    "name" => {
                        if pol_name.replace(self.value(option)?.to_owned()).is_some() {
                            return Err(self.invalid(option, format_args!("<name> is repeated")));
                        }
                    }
                    "volume" => {
                        if vol_name.replace(self.value(option)?.to_owned()).is_some() {
                            return Err(self.invalid(option, format_args!("<volume> is repeated")));
                        }
                    }
                    _ => {
                        return Err(self
                            .invalid(option, format_args!("unknown setting <{key}> in <policy>")));
                    }
                }
            }
            let pol_name = pol_name
                .ok_or_else(|| self.invalid(policy, format_args!("<policy> requires <name>")))?;
            let vol_name = vol_name
                .ok_or_else(|| self.invalid(policy, format_args!("<policy> requires <volume>")))?;
            if layout.policies.insert(pol_name.clone(), vol_name).is_some() {
                return Err(self.invalid(policy, format_args!("policy {pol_name} is repeated")));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::config::tests::parse_text;
    use coordinator::ErrorCode;
    use std::path::Path;

    #[test]
    fn storage_section_parses_paths_disks_volumes_and_policies() {
        let config = parse_text(
            "<coordinator>\
               <storage>\
                 <data_dir>data</data_dir>\
                 <max_segment_size>64M</max_segment_size>\
                 <recovery_journal>recovery</recovery_journal>\
                 <default_policy>cold_policy</default_policy>\
                 <disks>\
                   <disk><name>cold</name><path>data-cold</path></disk>\
                 </disks>\
                 <volumes>\
                   <volume><name>cold_volume</name><disk>cold</disk></volume>\
                 </volumes>\
                 <policies>\
                   <policy><name>cold_policy</name><volume>cold_volume</volume></policy>\
                 </policies>\
               </storage>\
             </coordinator>",
        )
        .unwrap();

        assert_eq!(
            config.storage.data_dir.as_deref(),
            Some(Path::new("/etc/coordinator/data"))
        );
        assert_eq!(config.storage.max_segment_size, 64 << 20);
        assert_eq!(
            config.storage.recovery_journal.as_deref(),
            Some(Path::new("/etc/coordinator/recovery"))
        );
        assert_eq!(config.storage.layout.default_policy, "cold_policy");
        assert_eq!(config.storage.layout.disks.len(), 1);
        assert_eq!(config.storage.layout.disks[0].name, "cold");
        assert_eq!(
            config.storage.layout.disks[0].path,
            Path::new("/etc/coordinator/data-cold")
        );
        assert_eq!(config.storage.layout.volumes.len(), 1);
        assert_eq!(config.storage.layout.volumes[0].name, "cold_volume");
        assert_eq!(config.storage.layout.volumes[0].disks, vec!["cold"]);
        assert_eq!(
            config
                .storage
                .layout
                .policies
                .get("cold_policy")
                .map(String::as_str),
            Some("cold_volume")
        );
    }

    #[test]
    fn invalid_storage_sections_are_rejected() {
        for bad in [
            "<coordinator><storage><max_segment_size>1K</max_segment_size></storage></coordinator>",
            "<coordinator><storage><disks><cold><path>p</path></cold></disks></storage></coordinator>",
            "<coordinator><storage><disks><disk><name>cold</name></disk></disks></storage></coordinator>",
            "<coordinator><storage><volumes><volume><name>v</name></volume></volumes></storage></coordinator>",
            "<coordinator><storage><policies><policy><name>p</name><volume>missing</volume></policy></policies></storage></coordinator>",
            "<coordinator><storage><default_policy>missing</default_policy></storage></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }
}
