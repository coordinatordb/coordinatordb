/*! `<storage>` XML configuration type and parser for data paths, segments, recovery journal, local/S3/Cloudflare R2 disks, multi-tier volumes, and ordered policies. */

use super::{File, name, parse_count, parse_size};
use crate::CliResult;
use coordinator_files::{
    DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT, DiskConfig, DiskKind, ObjectCacheConfig,
    ObjectStorageCommon, R2DiskConfig, R2Jurisdiction, S3DiskConfig, StorageConfig, VolumeConfig,
};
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
    /** Named local/object disks, multi-tier volumes, and ordered storage policies. */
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

fn parse_bool(value: &str) -> Option<bool> {
    if value.eq_ignore_ascii_case("true") || value == "1" {
        Some(true)
    } else if value.eq_ignore_ascii_case("false") || value == "0" {
        Some(false)
    } else {
        None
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

            let mut seen = BTreeSet::new();
            let mut disk_name: Option<String> = None;
            let mut disk_type: Option<String> = None;
            let mut disk_path: Option<PathBuf> = None;

            // S3 / R2 fields
            let mut account_id: Option<String> = None;
            let mut jurisdiction: Option<R2Jurisdiction> = None;
            let mut region: Option<String> = None;
            let mut endpoint: Option<String> = None;
            let mut force_path_style: Option<bool> = None;
            let mut allow_http: Option<bool> = None;
            let mut common = ObjectStorageCommon::default();
            let mut has_object_fields = false;

            for option in self.elements(disk)? {
                let key = option.tag_name().name();
                if !seen.insert(key) {
                    return Err(self.invalid(option, format_args!("<{key}> is repeated")));
                }
                match key {
                    "name" => {
                        disk_name = Some(self.value(option)?.to_owned());
                    }
                    "type" => {
                        disk_type = Some(self.value(option)?.to_ascii_lowercase());
                    }
                    "path" => {
                        let value = self.value(option)?;
                        disk_path = Some(self.resolve_dir_path(value));
                    }
                    "account_id" => {
                        has_object_fields = true;
                        account_id = Some(self.value(option)?.to_owned());
                    }
                    "jurisdiction" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        jurisdiction = Some(R2Jurisdiction::from_name(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<jurisdiction> must be default, eu, or fedramp, not \"{raw}\""
                                ),
                            )
                        })?);
                    }
                    "region" => {
                        has_object_fields = true;
                        region = Some(self.value(option)?.to_owned());
                    }
                    "endpoint" => {
                        has_object_fields = true;
                        endpoint = Some(self.value(option)?.to_owned());
                    }
                    "force_path_style" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        force_path_style = Some(parse_bool(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<force_path_style> must be true or false, not \"{raw}\""
                                ),
                            )
                        })?);
                    }
                    "allow_http" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        allow_http = Some(parse_bool(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!("<allow_http> must be true or false, not \"{raw}\""),
                            )
                        })?);
                    }
                    "bucket" => {
                        has_object_fields = true;
                        common.bucket = self.value(option)?.to_owned();
                    }
                    "prefix" => {
                        has_object_fields = true;
                        common.prefix = self.value(option)?.to_owned();
                    }
                    "access_key_id" => {
                        has_object_fields = true;
                        common.access_key_id = Some(self.value(option)?.to_owned());
                    }
                    "secret_access_key" => {
                        has_object_fields = true;
                        common.secret_access_key = Some(self.value(option)?.to_owned());
                    }
                    "session_token" => {
                        has_object_fields = true;
                        common.session_token = Some(self.value(option)?.to_owned());
                    }
                    "credentials_from_env" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.credentials_from_env = parse_bool(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<credentials_from_env> must be true or false, not \"{raw}\""
                                ),
                            )
                        })?;
                    }
                    "metadata_path" => {
                        has_object_fields = true;
                        let value = self.value(option)?;
                        common.metadata_path = self.resolve_dir_path(value);
                    }
                    "read_only" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.read_only = parse_bool(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!("<read_only> must be true or false, not \"{raw}\""),
                            )
                        })?;
                    }
                    "remote_metadata_sync" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.remote_metadata_sync = parse_bool(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<remote_metadata_sync> must be true or false, not \"{raw}\""
                                ),
                            )
                        })?;
                    }
                    "shared_bucket" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.shared_bucket = parse_bool(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<shared_bucket> must be true or false, not \"{raw}\""
                                ),
                            )
                        })?;
                    }
                    "gc_grace_period_sec" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        let secs = raw.parse::<u64>().map_err(|_| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<gc_grace_period_sec> must be a non-negative integer, not \"{raw}\""
                                ),
                            )
                        })?;
                        common.gc_grace_period_sec = Some(secs);
                    }
                    "multipart_chunk_size" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.multipart_chunk_size = parse_size(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!("<multipart_chunk_size> is invalid: \"{raw}\""),
                            )
                        })?;
                    }
                    "max_concurrency" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.max_concurrency = parse_count(raw)
                            .filter(|n| *n >= 1)
                            .ok_or_else(|| {
                                self.invalid(
                                    option,
                                    format_args!(
                                        "<max_concurrency> must be a positive integer, not \"{raw}\""
                                    ),
                                )
                            })?;
                    }
                    "request_timeout_ms" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.request_timeout_ms = raw
                            .parse::<u64>()
                            .ok()
                            .filter(|n| *n > 0)
                            .ok_or_else(|| {
                                self.invalid(
                                    option,
                                    format_args!(
                                        "<request_timeout_ms> must be a positive integer, not \"{raw}\""
                                    ),
                                )
                            })?;
                    }
                    "max_retries" => {
                        has_object_fields = true;
                        let raw = self.value(option)?;
                        common.max_retries = parse_count(raw).ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_retries> must be a non-negative integer, not \"{raw}\""
                                ),
                            )
                        })?;
                    }
                    "cache" => {
                        has_object_fields = true;
                        common.cache = Some(self.parse_object_cache(option)?);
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
            if !names.insert(disk_name.clone()) {
                return Err(self.invalid(disk, format_args!("disk {disk_name} is repeated")));
            }

            let kind_str = disk_type.as_deref().unwrap_or("local");
            let kind = match kind_str {
                "local" => {
                    if has_object_fields {
                        return Err(self.invalid(
                            disk,
                            format_args!(
                                "local disk {disk_name} cannot specify S3/R2 object storage settings"
                            ),
                        ));
                    }
                    let path = disk_path.ok_or_else(|| {
                        self.invalid(disk, format_args!("<disk> requires <path>"))
                    })?;
                    DiskKind::Local { path }
                }
                "s3" => {
                    if disk_path.is_some() {
                        return Err(self.invalid(
                            disk,
                            format_args!(
                                "S3 disk {disk_name} uses <metadata_path> and <bucket>, not <path>"
                            ),
                        ));
                    }
                    if account_id.is_some() || jurisdiction.is_some() {
                        return Err(self.invalid(
                            disk,
                            format_args!(
                                "S3 disk {disk_name} does not accept <account_id> or <jurisdiction> (use <type>r2</type>)"
                            ),
                        ));
                    }
                    if common.bucket.is_empty() {
                        return Err(self
                            .invalid(disk, format_args!("S3 disk {disk_name} requires <bucket>")));
                    }
                    if common.metadata_path.as_os_str().is_empty() {
                        return Err(self.invalid(
                            disk,
                            format_args!("S3 disk {disk_name} requires <metadata_path>"),
                        ));
                    }
                    DiskKind::S3(S3DiskConfig {
                        region: region.unwrap_or_else(|| "us-east-1".to_string()),
                        endpoint,
                        force_path_style: force_path_style.unwrap_or(false),
                        allow_http: allow_http.unwrap_or(false),
                        common,
                    })
                }
                "r2" => {
                    if disk_path.is_some() {
                        return Err(self.invalid(
                            disk,
                            format_args!(
                                "R2 disk {disk_name} uses <metadata_path> and <bucket>, not <path>"
                            ),
                        ));
                    }
                    if region.is_some() || force_path_style.is_some() {
                        return Err(self.invalid(
                            disk,
                            format_args!(
                                "R2 disk {disk_name} automatically sets region='auto' and path-style addressing"
                            ),
                        ));
                    }
                    if common.bucket.is_empty() {
                        return Err(self
                            .invalid(disk, format_args!("R2 disk {disk_name} requires <bucket>")));
                    }
                    if common.metadata_path.as_os_str().is_empty() {
                        return Err(self.invalid(
                            disk,
                            format_args!("R2 disk {disk_name} requires <metadata_path>"),
                        ));
                    }
                    let account_id = account_id.unwrap_or_default();
                    if account_id.is_empty() && endpoint.is_none() {
                        return Err(self.invalid(
                            disk,
                            format_args!(
                                "R2 disk {disk_name} requires <account_id> (or custom <endpoint>)"
                            ),
                        ));
                    }
                    DiskKind::R2(R2DiskConfig {
                        account_id,
                        jurisdiction: jurisdiction.unwrap_or_default(),
                        endpoint,
                        allow_http: allow_http.unwrap_or(false),
                        common,
                    })
                }
                other => {
                    return Err(self.invalid(
                        disk,
                        format_args!("unknown disk <type> \"{other}\" (expected local, s3, or r2)"),
                    ));
                }
            };

            layout.disks.push(DiskConfig {
                name: disk_name,
                kind,
            });
        }
        Ok(())
    }

    fn parse_object_cache(&self, node: Node<'a, 'input>) -> CliResult<ObjectCacheConfig> {
        self.no_attributes(node)?;
        let mut seen = BTreeSet::new();
        let mut path: Option<PathBuf> = None;
        let mut max_size = coordinator_files::DEFAULT_OBJECT_CACHE_MAX_SIZE;
        let mut block_size = coordinator_files::DEFAULT_OBJECT_CACHE_BLOCK_SIZE;
        let mut write_through = true;
        let mut verify_checksums = true;

        for child in self.elements(node)? {
            let key = child.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(child, format_args!("<{key}> is repeated in <cache>")));
            }
            match key {
                "path" => {
                    path = Some(self.resolve_dir_path(self.value(child)?));
                }
                "max_size" => {
                    let raw = self.value(child)?;
                    max_size = parse_size(raw).ok_or_else(|| {
                        self.invalid(child, format_args!("<max_size> is invalid: \"{raw}\""))
                    })?;
                }
                "block_size" => {
                    let raw = self.value(child)?;
                    block_size = parse_size(raw).ok_or_else(|| {
                        self.invalid(child, format_args!("<block_size> is invalid: \"{raw}\""))
                    })?;
                }
                "write_through" => {
                    let raw = self.value(child)?;
                    write_through = parse_bool(raw).ok_or_else(|| {
                        self.invalid(
                            child,
                            format_args!("<write_through> must be true or false, not \"{raw}\""),
                        )
                    })?;
                }
                "verify_checksums" => {
                    let raw = self.value(child)?;
                    verify_checksums = parse_bool(raw).ok_or_else(|| {
                        self.invalid(
                            child,
                            format_args!("<verify_checksums> must be true or false, not \"{raw}\""),
                        )
                    })?;
                }
                _ => {
                    return Err(
                        self.invalid(child, format_args!("unknown setting <{key}> in <cache>"))
                    );
                }
            }
        }

        let path =
            path.ok_or_else(|| self.invalid(node, format_args!("<cache> requires <path>")))?;
        Ok(ObjectCacheConfig {
            path,
            max_size,
            block_size,
            write_through,
            verify_checksums,
        })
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
            let mut max_disk_usage_percent: Option<u8> = None;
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
                    "max_disk_usage_percent" => {
                        let raw = self.value(option)?;
                        let parsed = raw
                            .parse::<u8>()
                            .ok()
                            .filter(|v| (1..=100).contains(v))
                            .ok_or_else(|| {
                                self.invalid(
                                    option,
                                    format_args!(
                                        "<max_disk_usage_percent> must be in 1..=100, not \"{raw}\""
                                    ),
                                )
                            })?;
                        if max_disk_usage_percent.replace(parsed).is_some() {
                            return Err(self.invalid(
                                option,
                                format_args!("<max_disk_usage_percent> is repeated"),
                            ));
                        }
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
                max_disk_usage_percent: max_disk_usage_percent
                    .unwrap_or(DEFAULT_VOLUME_MAX_DISK_USAGE_PERCENT),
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
            let mut volumes = Vec::new();
            for option in self.elements(policy)? {
                let key = option.tag_name().name();
                match key {
                    "name" => {
                        if pol_name.replace(self.value(option)?.to_owned()).is_some() {
                            return Err(self.invalid(option, format_args!("<name> is repeated")));
                        }
                    }
                    "volume" => {
                        volumes.push(self.value(option)?.to_owned());
                    }
                    _ => {
                        return Err(self
                            .invalid(option, format_args!("unknown setting <{key}> in <policy>")));
                    }
                }
            }
            let pol_name = pol_name
                .ok_or_else(|| self.invalid(policy, format_args!("<policy> requires <name>")))?;
            if volumes.is_empty() {
                return Err(self.invalid(
                    policy,
                    format_args!("<policy> requires at least one <volume>"),
                ));
            }
            if layout.policies.insert(pol_name.clone(), volumes).is_some() {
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
    use coordinator_files::{DiskKind, R2Jurisdiction};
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
            config.storage.layout.disks[0].local_path(),
            Some(Path::new("/etc/coordinator/data-cold"))
        );
        assert_eq!(config.storage.layout.volumes.len(), 1);
        assert_eq!(config.storage.layout.volumes[0].name, "cold_volume");
        assert_eq!(config.storage.layout.volumes[0].disks, vec!["cold"]);
        assert_eq!(
            config.storage.layout.policies.get("cold_policy"),
            Some(&vec!["cold_volume".to_string()])
        );
    }

    #[test]
    fn storage_section_parses_cloudflare_r2_s3_cache_and_tiered_policies() {
        let config = parse_text(
            "<coordinator>\
               <storage>\
                 <default_policy>tiered_r2</default_policy>\
                 <disks>\
                   <disk>\
                     <name>r2_cold</name>\
                     <type>r2</type>\
                     <account_id>0123456789abcdef0123456789abcdef</account_id>\
                     <jurisdiction>eu</jurisdiction>\
                     <bucket>prod-analytics</bucket>\
                     <prefix>cluster-a/shard-1</prefix>\
                     <access_key_id>AK_R2</access_key_id>\
                     <secret_access_key>SK_R2</secret_access_key>\
                     <metadata_path>meta-r2</metadata_path>\
                     <shared_bucket>true</shared_bucket>\
                     <gc_grace_period_sec>7200</gc_grace_period_sec>\
                     <multipart_chunk_size>16M</multipart_chunk_size>\
                     <max_concurrency>12</max_concurrency>\
                     <cache>\
                       <path>cache-r2</path>\
                       <max_size>50G</max_size>\
                       <block_size>1M</block_size>\
                       <write_through>true</write_through>\
                     </cache>\
                   </disk>\
                   <disk>\
                     <name>s3_archive</name>\
                     <type>s3</type>\
                     <region>eu-central-1</region>\
                     <endpoint>http://127.0.0.1:9000</endpoint>\
                     <force_path_style>true</force_path_style>\
                     <allow_http>true</allow_http>\
                     <bucket>archive-bucket</bucket>\
                     <credentials_from_env>true</credentials_from_env>\
                     <metadata_path>meta-s3</metadata_path>\
                     <read_only>true</read_only>\
                   </disk>\
                 </disks>\
                 <volumes>\
                   <volume>\
                     <name>hot_nvme</name>\
                     <disk>default</disk>\
                     <max_disk_usage_percent>80</max_disk_usage_percent>\
                   </volume>\
                   <volume><name>cold_r2</name><disk>r2_cold</disk></volume>\
                   <volume><name>archive_s3</name><disk>s3_archive</disk></volume>\
                 </volumes>\
                 <policies>\
                   <policy>\
                     <name>tiered_r2</name>\
                     <volume>hot_nvme</volume>\
                     <volume>cold_r2</volume>\
                   </policy>\
                 </policies>\
               </storage>\
             </coordinator>",
        )
        .unwrap();

        assert_eq!(config.storage.layout.disks.len(), 2);
        match &config.storage.layout.disks[0].kind {
            DiskKind::R2(r2) => {
                assert_eq!(r2.account_id, "0123456789abcdef0123456789abcdef");
                assert_eq!(r2.jurisdiction, R2Jurisdiction::Eu);
                assert_eq!(
                    r2.resolved_endpoint(),
                    "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
                );
                assert_eq!(r2.common.bucket, "prod-analytics");
                assert_eq!(r2.common.prefix, "cluster-a/shard-1");
                assert!(r2.common.shared_bucket);
                assert_eq!(r2.common.effective_gc_grace_period_sec(), 7200);
                assert_eq!(r2.common.multipart_chunk_size, 16 << 20);
                assert_eq!(r2.common.max_concurrency, 12);
                let cache = r2.common.cache.as_ref().expect("cache");
                assert_eq!(cache.path, Path::new("/etc/coordinator/cache-r2"));
                assert_eq!(cache.max_size, 50 << 30);
                assert_eq!(cache.block_size, 1 << 20);
                // Ensure secrets are redacted in Debug output.
                let dbg = format!("{r2:?}");
                assert!(!dbg.contains("AK_R2"));
                assert!(!dbg.contains("SK_R2"));
            }
            other => panic!("expected R2 disk, got {other:?}"),
        }
        match &config.storage.layout.disks[1].kind {
            DiskKind::S3(s3) => {
                assert_eq!(s3.region, "eu-central-1");
                assert!(s3.force_path_style);
                assert!(s3.allow_http);
                assert!(s3.common.read_only);
                assert!(s3.common.credentials_from_env);
            }
            other => panic!("expected S3 disk, got {other:?}"),
        }
        assert_eq!(config.storage.layout.volumes[0].max_disk_usage_percent, 80);
        assert_eq!(
            config.storage.layout.policies.get("tiered_r2"),
            Some(&vec!["hot_nvme".to_string(), "cold_r2".to_string()])
        );
    }

    #[test]
    fn invalid_storage_sections_are_rejected() {
        for bad in [
            "<coordinator><storage><max_segment_size>1K</max_segment_size></storage></coordinator>",
            "<coordinator><storage><disks><cold><path>p</path></cold></disks></storage></coordinator>",
            "<coordinator><storage><disks><disk><name>cold</name></disk></disks></storage></coordinator>",
            "<coordinator><storage><disks><disk><name>r2</name><type>r2</type><bucket>b</bucket><metadata_path>m</metadata_path></disk></disks></storage></coordinator>",
            "<coordinator><storage><disks><disk><name>s3</name><type>s3</type><endpoint>http://127.0.0.1:9000</endpoint><bucket>b</bucket><metadata_path>m</metadata_path></disk></disks></storage></coordinator>",
            "<coordinator><storage><volumes><volume><name>v</name></volume></volumes></storage></coordinator>",
            "<coordinator><storage><volumes><volume><name>v</name><disk>default</disk><max_disk_usage_percent>0</max_disk_usage_percent></volume></volumes></storage></coordinator>",
            "<coordinator><storage><policies><policy><name>p</name><volume>missing</volume></policy></policies></storage></coordinator>",
            "<coordinator><storage><default_policy>missing</default_policy></storage></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }
}
