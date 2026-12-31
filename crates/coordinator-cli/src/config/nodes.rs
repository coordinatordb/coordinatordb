/*!
 * Scalable object-based `<cluster>` XML configuration parser.
 *
 * Parses `<self>` (local node identity with optional `${ENV_VAR}` expansion in `<id>`
 * and `<address>`, personal `<secret>` or `<secret_file>`, and local `<replicas>`),
 * `<defaults>` (cluster-wide placement, disk threshold, error policy, and timeouts),
 * and `<nodes>` containing repeatable `<node>` entries (each with its own `<address>`,
 * personal `<secret>`, `<secret_file>`, or `<user>`/`<password>`, nested `<tls>`,
 * overrides, and `<replicas>`). Shared `<nodes>` lists may include this server's own
 * `<id>`; the self-matching entry is validated and excluded from `remote_shards`.
 */

use super::{DEFAULT_PORT, File, name, parse_bool};
use crate::CliResult;
use coordinator_cluster::{
    AckLevel, ClusterConfig, ConsensusConfig, NodeAuth, NodeEndpoint, NodeRoleKind, NodeTls,
    OnNodeError, OnSyncTimeout, PlacementKind, ReadPreference, RemoteShardConfig,
    ReplicationConfig, ReplicationMode, SelfNodeConfig, WireCompression,
};
use roxmltree::Node;
use std::collections::BTreeSet;

struct ClusterDefaults {
    max_disk_usage_percent: u8,
    placement: PlacementKind,
    on_node_error: OnNodeError,
    timeout_ms: u64,
    health_interval_ms: u64,
    compression: WireCompression,
    shuffle_broadcast_threshold_bytes: u64,
    shuffle_buffer_bytes: u64,
    shuffle_timeout_ms: u64,
    replication: ReplicationConfig,
}

impl Default for ClusterDefaults {
    fn default() -> Self {
        let base = ClusterConfig::default();
        Self {
            max_disk_usage_percent: base.max_disk_usage_percent,
            placement: base.placement,
            on_node_error: base.on_node_error,
            timeout_ms: base.timeout_ms,
            health_interval_ms: base.health_interval_ms,
            compression: base.compression,
            shuffle_broadcast_threshold_bytes: base.shuffle_broadcast_threshold_bytes,
            shuffle_buffer_bytes: base.shuffle_buffer_bytes,
            shuffle_timeout_ms: base.shuffle_timeout_ms,
            replication: base.replication,
        }
    }
}

impl<'a, 'input> File<'a, 'input> {
    /** Validate `<cluster>` and build its [`ClusterConfig`]. */
    pub(super) fn cluster(&self, section: Node<'a, 'input>) -> CliResult<ClusterConfig> {
        self.no_attributes(section)?;
        let mut self_el = None;
        let mut defaults_el = None;
        let mut consensus_el = None;
        let mut nodes_el = None;

        for child in self.elements(section)? {
            match child.tag_name().name() {
                "self" => {
                    if self_el.replace(child).is_some() {
                        return Err(self.invalid(child, format_args!("<self> is repeated")));
                    }
                }
                "defaults" => {
                    if defaults_el.replace(child).is_some() {
                        return Err(self.invalid(child, format_args!("<defaults> is repeated")));
                    }
                }
                "consensus" => {
                    if consensus_el.replace(child).is_some() {
                        return Err(self.invalid(child, format_args!("<consensus> is repeated")));
                    }
                }
                "nodes" => {
                    if nodes_el.replace(child).is_some() {
                        return Err(self.invalid(child, format_args!("<nodes> is repeated")));
                    }
                }
                _ => {
                    return Err(self.invalid(
                        child,
                        format_args!("unknown setting <{}> in <cluster>", name(child)),
                    ));
                }
            }
        }

        let defaults = match defaults_el {
            Some(el) => self.parse_cluster_defaults(el)?,
            None => ClusterDefaults::default(),
        };
        let consensus = match consensus_el {
            Some(el) => self.parse_consensus_config(el)?,
            None => ConsensusConfig::default(),
        };

        let mut seen_remote_ids = BTreeSet::new();
        let mut self_node = match self_el {
            Some(el) => self.parse_self_node(el, &defaults, &mut seen_remote_ids)?,
            None => SelfNodeConfig {
                max_disk_usage_percent: defaults.max_disk_usage_percent,
                ..SelfNodeConfig::default()
            },
        };

        let mut remote_shards = Vec::new();
        let mut seen_self_in_nodes = false;
        if let Some(el) = nodes_el {
            self.no_attributes(el)?;
            for node_el in self.elements(el)? {
                if node_el.tag_name().name() != "node" {
                    return Err(self.invalid(
                        node_el,
                        format_args!("expected <node> inside <nodes>, not <{}>", name(node_el)),
                    ));
                }
                let (primary, replicas_el) = self.parse_endpoint(node_el, &defaults, true)?;
                if primary.id == self_node.id {
                    if seen_self_in_nodes {
                        return Err(self.invalid(
                            node_el,
                            format_args!("duplicate node <id> \"{}\"", primary.id),
                        ));
                    }
                    seen_self_in_nodes = true;
                    match self_node.address.as_deref() {
                        Some(self_addr) if self_addr != primary.address => {
                            return Err(self.invalid(
                                node_el,
                                format_args!(
                                    "<node> \"{}\" address \"{}\" does not match <self><address> \"{}\"",
                                    primary.id, primary.address, self_addr
                                ),
                            ));
                        }
                        None => {
                            self_node.address = Some(primary.address);
                        }
                        Some(_) => {}
                    }
                    if let Some(rep_el) = replicas_el {
                        if !self_node.replicas.is_empty() {
                            return Err(self.invalid(
                                rep_el,
                                format_args!(
                                    "<node> \"{}\" cannot declare <replicas> when <self> already declares <replicas>",
                                    self_node.id
                                ),
                            ));
                        }
                        let replicas = self.parse_replicas(
                            rep_el,
                            &defaults,
                            &self_node.id,
                            &mut seen_remote_ids,
                        )?;
                        if self_node.role == NodeRoleKind::Replica && !replicas.is_empty() {
                            return Err(self.invalid(
                                rep_el,
                                format_args!(
                                    "<self> with <role>replica</role> cannot declare nested <replicas>"
                                ),
                            ));
                        }
                        self_node.replicas = replicas;
                    }
                    continue;
                }
                if !seen_remote_ids.insert(primary.id.clone()) {
                    return Err(self.invalid(
                        node_el,
                        format_args!("duplicate node <id> \"{}\"", primary.id),
                    ));
                }
                let replicas = match replicas_el {
                    Some(rep_el) => {
                        self.parse_replicas(rep_el, &defaults, &self_node.id, &mut seen_remote_ids)?
                    }
                    None => Vec::new(),
                };
                remote_shards.push(RemoteShardConfig {
                    id: primary.id.clone(),
                    primary,
                    replicas,
                });
            }
        }

        Ok(ClusterConfig {
            configured: true,
            self_node,
            max_disk_usage_percent: defaults.max_disk_usage_percent,
            placement: defaults.placement,
            on_node_error: defaults.on_node_error,
            timeout_ms: defaults.timeout_ms,
            health_interval_ms: defaults.health_interval_ms,
            compression: defaults.compression,
            shuffle_broadcast_threshold_bytes: defaults.shuffle_broadcast_threshold_bytes,
            shuffle_buffer_bytes: defaults.shuffle_buffer_bytes,
            shuffle_timeout_ms: defaults.shuffle_timeout_ms,
            replication: defaults.replication,
            consensus,
            remote_shards,
        })
    }

    fn parse_cluster_defaults(&self, el: Node<'a, 'input>) -> CliResult<ClusterDefaults> {
        self.no_attributes(el)?;
        let mut defaults = ClusterDefaults::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(el)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            if key == "replication" {
                defaults.replication = self.parse_replication_config(option)?;
                continue;
            }
            let value = self.value(option)?;
            match key {
                "max_disk_usage_percent" => {
                    defaults.max_disk_usage_percent = parse_disk_percent(self, option, value)?;
                }
                "placement" => {
                    defaults.placement = match value {
                        "most_free" => PlacementKind::MostFree,
                        "fill_local_first" => PlacementKind::FillLocalFirst,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!(
                                    "<placement> must be most_free or fill_local_first, not \"{value}\""
                                ),
                            ));
                        }
                    };
                }
                "on_node_error" => {
                    defaults.on_node_error = match value {
                        "skip" => OnNodeError::Skip,
                        "fail" => OnNodeError::Fail,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!(
                                    "<on_node_error> must be skip or fail, not \"{value}\""
                                ),
                            ));
                        }
                    };
                }
                "timeout_ms" => {
                    defaults.timeout_ms = parse_timeout_ms(self, option, value)?;
                }
                "compression" => {
                    defaults.compression = WireCompression::from_name(value).ok_or_else(|| {
                        self.invalid(
                            option,
                            format_args!(
                                "<compression> must be lz4, zstd, or none, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "shuffle_broadcast_threshold_bytes" => {
                    defaults.shuffle_broadcast_threshold_bytes =
                        value.parse::<u64>().map_err(|_| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<shuffle_broadcast_threshold_bytes> must be a non-negative integer, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "shuffle_buffer_bytes" => {
                    defaults.shuffle_buffer_bytes = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&b| b >= 64 * 1024)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<shuffle_buffer_bytes> must be an integer of at least 65536, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "shuffle_timeout_ms" => {
                    defaults.shuffle_timeout_ms = parse_timeout_ms(self, option, value)?;
                }
                "health_interval_ms" => {
                    defaults.health_interval_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&ms| ms >= 500)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<health_interval_ms> must be an integer of at least 500, not \"{value}\""
                                ),
                            )
                        })?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <defaults>"),
                    ));
                }
            }
        }
        Ok(defaults)
    }

    fn parse_self_node(
        &self,
        el: Node<'a, 'input>,
        defaults: &ClusterDefaults,
        seen_remote_ids: &mut BTreeSet<String>,
    ) -> CliResult<SelfNodeConfig> {
        self.no_attributes(el)?;
        let mut config = SelfNodeConfig {
            max_disk_usage_percent: defaults.max_disk_usage_percent,
            ..SelfNodeConfig::default()
        };
        let mut seen = BTreeSet::new();
        let mut replicas_el = None;
        let mut secret_file_el = None;

        for option in self.elements(el)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            match key {
                "id" => {
                    let value = self.expand_env(option, self.value(option)?)?;
                    if value.is_empty() {
                        return Err(self.invalid(option, format_args!("<id> must not be empty")));
                    }
                    config.id = value;
                }
                "address" => {
                    let value = self.expand_env(option, self.value(option)?)?;
                    config.address = Some(normalize_node_address(self, option, &value)?);
                }
                "secret" => {
                    let value = self.value(option)?;
                    if value.is_empty() {
                        return Err(
                            self.invalid(option, format_args!("<secret> must not be empty"))
                        );
                    }
                    config.secret = Some(value.to_owned());
                }
                "secret_file" => {
                    secret_file_el = Some(option);
                }
                "role" => {
                    let value = self.value(option)?;
                    config.role = match value {
                        "primary" => NodeRoleKind::Primary,
                        "replica" => NodeRoleKind::Replica,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!("<role> must be primary or replica, not \"{value}\""),
                            ));
                        }
                    };
                }
                "replica_of" => {
                    let value = self.value(option)?;
                    if value.is_empty() {
                        return Err(
                            self.invalid(option, format_args!("<replica_of> must not be empty"))
                        );
                    }
                    config.replica_of = Some(value.to_owned());
                }
                "weight" => {
                    let value = self.value(option)?;
                    config.weight = parse_weight(self, option, value)?;
                }
                "max_disk_usage_percent" => {
                    let value = self.value(option)?;
                    config.max_disk_usage_percent = parse_disk_percent(self, option, value)?;
                }
                "replicas" => replicas_el = Some(option),
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <self>"))
                    );
                }
            }
        }

        if config.secret.is_some() && secret_file_el.is_some() {
            return Err(self.invalid(
                el,
                format_args!("<self> cannot combine <secret> and <secret_file>"),
            ));
        }
        if let Some(sf_el) = secret_file_el {
            config.secret = Some(self.secret_file(sf_el)?);
        }
        if let Some(rep_el) = replicas_el {
            config.replicas = self.parse_replicas(rep_el, defaults, &config.id, seen_remote_ids)?;
        }
        if config.role == NodeRoleKind::Replica && !config.replicas.is_empty() {
            return Err(self.invalid(
                el,
                format_args!("<self> with <role>replica</role> cannot declare nested <replicas>"),
            ));
        }
        Ok(config)
    }

    /**
     * Expand `${ENV_VAR}` references strictly inside `<self><id>` and `<self><address>`.
     *
     * Literal values without `${` pass through untouched.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` naming the tag, variable, and position when `${` is
     * unclosed, the variable name does not match `[A-Za-z_][A-Za-z0-9_]*`, the variable
     * is unset or whitespace-only, or the expanded result is empty.
     */
    fn expand_env(&self, option: Node<'a, 'input>, raw: &str) -> CliResult<String> {
        if !raw.contains("${") {
            return Ok(raw.to_owned());
        }
        let tag = name(option);
        let mut out = String::with_capacity(raw.len());
        let mut rest = raw;
        while let Some(start) = rest.find("${") {
            out.push_str(&rest[..start]);
            let after_open = &rest[start + 2..];
            let Some(end) = after_open.find('}') else {
                return Err(self.invalid(
                    option,
                    format_args!("<{tag}> has an unclosed environment variable reference"),
                ));
            };
            let var_name = &after_open[..end];
            if !is_valid_env_var_name(var_name) {
                return Err(self.invalid(
                    option,
                    format_args!(
                        "<{tag}> has invalid environment variable name \"${{{var_name}}}\""
                    ),
                ));
            }
            let Some(val) = (self.env)(var_name) else {
                return Err(self.invalid(
                    option,
                    format_args!(
                        "<{tag}> references unset environment variable \"${{{var_name}}}\""
                    ),
                ));
            };
            if val.trim().is_empty() {
                return Err(self.invalid(
                    option,
                    format_args!(
                        "<{tag}> references empty environment variable \"${{{var_name}}}\""
                    ),
                ));
            }
            out.push_str(&val);
            rest = &after_open[end + 1..];
        }
        out.push_str(rest);
        let trimmed = out.trim();
        if trimmed.is_empty() {
            return Err(self.invalid(option, format_args!("<{tag}> must not be empty")));
        }
        Ok(trimmed.to_owned())
    }

    fn parse_consensus_config(&self, el: Node<'a, 'input>) -> CliResult<ConsensusConfig> {
        self.no_attributes(el)?;
        let mut cfg = ConsensusConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(el)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "election_timeout_min_ms" => {
                    cfg.election_timeout_min_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&ms| ms >= 50)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<election_timeout_min_ms> must be an integer >= 50, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "election_timeout_max_ms" => {
                    cfg.election_timeout_max_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&ms| ms >= 100)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<election_timeout_max_ms> must be an integer >= 100, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "heartbeat_interval_ms" => {
                    cfg.heartbeat_interval_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&ms| ms >= 20)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<heartbeat_interval_ms> must be an integer >= 20, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "failover_timeout_ms" => {
                    cfg.failover_timeout_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&ms| ms >= 500)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<failover_timeout_ms> must be an integer >= 500, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "max_voters" => {
                    cfg.max_voters =
                        value
                            .parse::<usize>()
                            .ok()
                            .filter(|&n| n >= 1)
                            .ok_or_else(|| {
                                self.invalid(
                                    option,
                                    format_args!(
                                        "<max_voters> must be an integer >= 1, not \"{value}\""
                                    ),
                                )
                            })?;
                }
                "auto_failover" => {
                    cfg.auto_failover = parse_bool(self, option, value)?;
                }
                "snapshot_threshold_logs" => {
                    cfg.snapshot_threshold_logs = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&n| n >= 10)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<snapshot_threshold_logs> must be an integer >= 10, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "rpc_timeout_ms" => {
                    cfg.rpc_timeout_ms = parse_timeout_ms(self, option, value)?;
                }
                "auto_finalize_upgrade" => {
                    cfg.auto_finalize_upgrade = parse_bool(self, option, value)?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <consensus>"),
                    ));
                }
            }
        }
        if cfg.election_timeout_max_ms <= cfg.election_timeout_min_ms {
            return Err(self.invalid(
                el,
                format_args!(
                    "<election_timeout_max_ms> ({}) must be greater than <election_timeout_min_ms> ({})",
                    cfg.election_timeout_max_ms, cfg.election_timeout_min_ms
                ),
            ));
        }
        if cfg.heartbeat_interval_ms >= cfg.election_timeout_min_ms {
            return Err(self.invalid(
                el,
                format_args!(
                    "<heartbeat_interval_ms> ({}) must be less than <election_timeout_min_ms> ({})",
                    cfg.heartbeat_interval_ms, cfg.election_timeout_min_ms
                ),
            ));
        }
        Ok(cfg)
    }

    fn parse_replication_config(&self, el: Node<'a, 'input>) -> CliResult<ReplicationConfig> {
        self.no_attributes(el)?;
        let mut cfg = ReplicationConfig::default();
        let mut seen = BTreeSet::new();
        for option in self.elements(el)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "mode" => {
                    cfg.mode = match value {
                        "async" => ReplicationMode::Async,
                        "semi_sync" => ReplicationMode::SemiSync,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!("<mode> must be async or semi_sync, not \"{value}\""),
                            ));
                        }
                    };
                }
                "min_sync_replicas" => {
                    cfg.min_sync_replicas = value.parse::<usize>().map_err(|_| {
                        self.invalid(
                            option,
                            format_args!("<min_sync_replicas> must be a non-negative integer, not \"{value}\""),
                        )
                    })?;
                }
                "ack_level" => {
                    cfg.ack_level = match value {
                        "received" => AckLevel::Received,
                        "durable" => AckLevel::Durable,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!(
                                    "<ack_level> must be received or durable, not \"{value}\""
                                ),
                            ));
                        }
                    };
                }
                "sync_timeout_ms" => {
                    cfg.sync_timeout_ms = value
                        .parse::<u64>()
                        .ok()
                        .filter(|&ms| ms >= 50)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<sync_timeout_ms> must be at least 50, not \"{value}\""
                                ),
                            )
                        })?;
                }
                "on_sync_timeout" => {
                    cfg.on_sync_timeout = match value {
                        "fail" => OnSyncTimeout::Fail,
                        "degrade_to_async" => OnSyncTimeout::DegradeToAsync,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!("<on_sync_timeout> must be fail or degrade_to_async, not \"{value}\""),
                            ));
                        }
                    };
                }
                "read_preference" => {
                    cfg.read_preference = match value {
                        "primary_first" => ReadPreference::PrimaryFirst,
                        "prefer_replica" => ReadPreference::PreferReplica,
                        "round_robin" => ReadPreference::RoundRobin,
                        _ => {
                            return Err(self.invalid(
                                option,
                                format_args!("<read_preference> must be primary_first, prefer_replica, or round_robin, not \"{value}\""),
                            ));
                        }
                    };
                }
                "max_replication_lag_ms" => {
                    cfg.max_replication_lag_ms = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            option,
                            format_args!("<max_replication_lag_ms> must be a non-negative integer, not \"{value}\""),
                        )
                    })?;
                }
                "allow_stale_fallback" => {
                    cfg.allow_stale_fallback = parse_bool(self, option, value)?;
                }
                "max_log_bytes" => {
                    cfg.max_log_bytes = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            option,
                            format_args!(
                                "<max_log_bytes> must be a non-negative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "log_retention_sec" => {
                    cfg.log_retention_sec = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            option,
                            format_args!("<log_retention_sec> must be a non-negative integer, not \"{value}\""),
                        )
                    })?;
                }
                "pin_max_bytes" => {
                    cfg.pin_max_bytes = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            option,
                            format_args!(
                                "<pin_max_bytes> must be a non-negative integer, not \"{value}\""
                            ),
                        )
                    })?;
                }
                "max_bootstrap_bytes_per_sec" => {
                    cfg.max_bootstrap_bytes_per_sec = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            option,
                            format_args!("<max_bootstrap_bytes_per_sec> must be a non-negative integer, not \"{value}\""),
                        )
                    })?;
                }
                "max_inflight_entries" => {
                    cfg.max_inflight_entries = value
                        .parse::<usize>()
                        .ok()
                        .filter(|&v| v >= 1)
                        .ok_or_else(|| {
                            self.invalid(
                                option,
                                format_args!(
                                    "<max_inflight_entries> must be at least 1, not \"{value}\""
                                ),
                            )
                        })?;
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <replication>"),
                    ));
                }
            }
        }
        Ok(cfg)
    }

    fn parse_replicas(
        &self,
        el: Node<'a, 'input>,
        defaults: &ClusterDefaults,
        self_id: &str,
        seen_remote_ids: &mut BTreeSet<String>,
    ) -> CliResult<Vec<NodeEndpoint>> {
        self.no_attributes(el)?;
        let mut replicas = Vec::new();
        for child in self.elements(el)? {
            if child.tag_name().name() != "replica" {
                return Err(self.invalid(
                    child,
                    format_args!(
                        "expected <replica> inside <replicas>, not <{}>",
                        name(child)
                    ),
                ));
            }
            let (endpoint, _) = self.parse_endpoint(child, defaults, false)?;
            if endpoint.id == self_id || !seen_remote_ids.insert(endpoint.id.clone()) {
                return Err(self.invalid(
                    child,
                    format_args!("duplicate node <id> \"{}\"", endpoint.id),
                ));
            }
            replicas.push(endpoint);
        }
        Ok(replicas)
    }

    fn parse_node_tls(&self, el: Node<'a, 'input>) -> CliResult<NodeTls> {
        self.no_attributes(el)?;
        let mut enabled = false;
        let mut ca_path = None;
        let mut seen = BTreeSet::new();
        for option in self.elements(el)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            let value = self.value(option)?;
            match key {
                "enabled" => enabled = parse_bool(self, option, value)?,
                "ca" => ca_path = Some(self.file_path(option, value)?),
                _ => {
                    return Err(
                        self.invalid(option, format_args!("unknown setting <{key}> in <tls>"))
                    );
                }
            }
        }
        if ca_path.is_some() && !enabled {
            return Err(self.invalid(
                el,
                format_args!("<tls> with <ca> requires <enabled>true</enabled>"),
            ));
        }
        Ok(NodeTls { enabled, ca_path })
    }

    fn parse_endpoint(
        &self,
        el: Node<'a, 'input>,
        defaults: &ClusterDefaults,
        allow_replicas: bool,
    ) -> CliResult<(NodeEndpoint, Option<Node<'a, 'input>>)> {
        self.no_attributes(el)?;
        let container_tag = el.tag_name().name();
        let mut id: Option<String> = None;
        let mut address: Option<String> = None;
        let mut secret: Option<String> = None;
        let mut secret_file_el: Option<Node<'a, 'input>> = None;
        let mut user: Option<String> = None;
        let mut password: Option<String> = None;
        let mut tls = NodeTls::default();
        let mut weight = 1u32;
        let mut max_disk_usage_percent = defaults.max_disk_usage_percent;
        let mut timeout_ms = defaults.timeout_ms;
        let mut replicas_el = None;
        let mut seen = BTreeSet::new();

        for option in self.elements(el)? {
            let key = option.tag_name().name();
            if !seen.insert(key) {
                return Err(self.invalid(option, format_args!("<{key}> is repeated")));
            }
            match key {
                "id" => {
                    let value = self.value(option)?;
                    if value.is_empty() {
                        return Err(self.invalid(option, format_args!("<id> must not be empty")));
                    }
                    id = Some(value.to_owned());
                }
                "address" => {
                    let value = self.value(option)?;
                    address = Some(normalize_node_address(self, option, value)?);
                }
                "secret" => {
                    let value = self.value(option)?;
                    if value.is_empty() {
                        return Err(
                            self.invalid(option, format_args!("<secret> must not be empty"))
                        );
                    }
                    secret = Some(value.to_owned());
                }
                "secret_file" => {
                    secret_file_el = Some(option);
                }
                "user" => {
                    let value = self.value(option)?;
                    if value.is_empty() {
                        return Err(self.invalid(option, format_args!("<user> must not be empty")));
                    }
                    user = Some(value.to_owned());
                }
                "password" => {
                    password = Some(self.value(option)?.to_owned());
                }
                "tls" => {
                    tls = self.parse_node_tls(option)?;
                }
                "weight" => {
                    let value = self.value(option)?;
                    weight = parse_weight(self, option, value)?;
                }
                "max_disk_usage_percent" => {
                    let value = self.value(option)?;
                    max_disk_usage_percent = parse_disk_percent(self, option, value)?;
                }
                "timeout_ms" => {
                    let value = self.value(option)?;
                    timeout_ms = parse_timeout_ms(self, option, value)?;
                }
                "replicas" if allow_replicas => {
                    replicas_el = Some(option);
                }
                _ => {
                    return Err(self.invalid(
                        option,
                        format_args!("unknown setting <{key}> in <{container_tag}>"),
                    ));
                }
            }
        }

        let address = address.ok_or_else(|| {
            self.invalid(
                el,
                format_args!("<{container_tag}> requires an <address> element"),
            )
        })?;
        if secret.is_some() && secret_file_el.is_some() {
            return Err(self.invalid(
                el,
                format_args!("<{container_tag}> cannot combine <secret> and <secret_file>"),
            ));
        }
        if (secret.is_some() || secret_file_el.is_some()) && (user.is_some() || password.is_some())
        {
            return Err(self.invalid(
                el,
                format_args!(
                    "<{container_tag}> cannot combine <secret> or <secret_file> with <user> or <password>"
                ),
            ));
        }
        if password.is_some() && user.is_none() {
            return Err(self.invalid(
                el,
                format_args!("<{container_tag}> with <password> also requires <user>"),
            ));
        }
        if let Some(sf_el) = secret_file_el {
            secret = Some(self.secret_file(sf_el)?);
        }

        let auth = match (secret, user) {
            (Some(s), _) => NodeAuth::Secret(s),
            (None, Some(u)) => NodeAuth::UserPassword { user: u, password },
            (None, None) => NodeAuth::Anonymous,
        };
        let resolved_id = id.unwrap_or_else(|| address.clone());

        Ok((
            NodeEndpoint {
                id: resolved_id,
                address,
                auth,
                tls,
                weight,
                max_disk_usage_percent,
                timeout_ms,
            },
            replicas_el,
        ))
    }
}

fn is_valid_env_var_name(var_name: &str) -> bool {
    let mut bytes = var_name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn parse_disk_percent(file: &File<'_, '_>, option: Node<'_, '_>, value: &str) -> CliResult<u8> {
    value
        .parse::<u8>()
        .ok()
        .filter(|&p| (1..=99).contains(&p))
        .ok_or_else(|| {
            file.invalid(
                option,
                format_args!(
                    "<max_disk_usage_percent> must be an integer from 1 to 99, not \"{value}\""
                ),
            )
        })
}

fn parse_timeout_ms(file: &File<'_, '_>, option: Node<'_, '_>, value: &str) -> CliResult<u64> {
    let tag = option.tag_name().name();
    value
        .parse::<u64>()
        .ok()
        .filter(|&ms| ms >= 100)
        .ok_or_else(|| {
            file.invalid(
                option,
                format_args!("<{tag}> must be an integer of at least 100, not \"{value}\""),
            )
        })
}

fn parse_weight(file: &File<'_, '_>, option: Node<'_, '_>, value: &str) -> CliResult<u32> {
    value
        .parse::<u32>()
        .ok()
        .filter(|&w| w >= 1)
        .ok_or_else(|| {
            file.invalid(
                option,
                format_args!("<weight> must be a positive integer, not \"{value}\""),
            )
        })
}

/** Validate `host[:port]` or `[ipv6][:port]`, appending [`DEFAULT_PORT`] when omitted. */
fn normalize_node_address(
    file: &File<'_, '_>,
    option: Node<'_, '_>,
    value: &str,
) -> CliResult<String> {
    if value.is_empty() || value.contains("://") || value.chars().any(char::is_whitespace) {
        return Err(file.invalid(
            option,
            format_args!("<address> must be host[:port], not \"{value}\""),
        ));
    }
    if let Some(rest) = value.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return Err(file.invalid(
                option,
                format_args!("<address> has an unclosed IPv6 bracket: \"{value}\""),
            ));
        };
        if host.is_empty() {
            return Err(file.invalid(option, format_args!("<address> host must not be empty")));
        }
        if after.is_empty() {
            return Ok(format!("[{host}]:{DEFAULT_PORT}"));
        }
        let Some(port_str) = after.strip_prefix(':') else {
            return Err(file.invalid(
                option,
                format_args!("<address> must be [host]:port, not \"{value}\""),
            ));
        };
        let port = parse_valid_port(file, option, port_str)?;
        return Ok(format!("[{host}]:{port}"));
    }
    if let Some((host, port_str)) = value.rsplit_once(':') {
        if host.is_empty() || host.contains(':') {
            return Err(file.invalid(
                option,
                format_args!("<address> must be host[:port] (bracket IPv6), not \"{value}\""),
            ));
        }
        let port = parse_valid_port(file, option, port_str)?;
        return Ok(format!("{host}:{port}"));
    }
    Ok(format!("{value}:{DEFAULT_PORT}"))
}

fn parse_valid_port(file: &File<'_, '_>, option: Node<'_, '_>, port_str: &str) -> CliResult<u16> {
    port_str
        .parse::<u16>()
        .ok()
        .filter(|&p| p >= 1)
        .ok_or_else(|| {
            file.invalid(
                option,
                format_args!("<address> port must be 1..=65535, not \"{port_str}\""),
            )
        })
}

#[cfg(test)]
mod tests {
    use crate::config::tests::{parse_file_with_env, parse_text, parse_text_with_env};
    use coordinator::ErrorCode;
    use coordinator_cluster::{NodeAuth, OnNodeError, PlacementKind};
    use std::path::Path;

    #[test]
    fn cluster_section_parses_self_defaults_nodes_and_replicas() {
        let config = parse_text(
            "<coordinator>\
               <cluster>\
                 <self>\
                   <id>node-1</id>\
                   <secret>self_secret_1</secret>\
                   <weight>2</weight>\
                   <replicas>\
                     <replica>\
                       <id>node-1-r1</id>\
                       <address>10.0.0.11</address>\
                       <secret>rep_secret_11</secret>\
                     </replica>\
                   </replicas>\
                 </self>\
                 <defaults>\
                   <max_disk_usage_percent>85</max_disk_usage_percent>\
                   <placement>fill_local_first</placement>\
                   <on_node_error>fail</on_node_error>\
                   <timeout_ms>1500</timeout_ms>\
                   <health_interval_ms>2000</health_interval_ms>\
                 </defaults>\
                 <nodes>\
                   <node>\
                     <id>node-2</id>\
                     <address>10.0.0.2:24701</address>\
                     <secret>secret_2</secret>\
                     <max_disk_usage_percent>92</max_disk_usage_percent>\
                     <tls>\
                       <enabled>true</enabled>\
                       <ca>certs/ca.pem</ca>\
                     </tls>\
                     <replicas>\
                       <replica>\
                         <id>node-2-r1</id>\
                         <address>10.0.0.21:24701</address>\
                         <user>cluster</user>\
                         <password>pw21</password>\
                       </replica>\
                     </replicas>\
                   </node>\
                 </nodes>\
               </cluster>\
             </coordinator>",
        )
        .unwrap();

        let n = &config.cluster;
        assert_eq!(n.self_node.id, "node-1");
        assert_eq!(n.self_node.secret.as_deref(), Some("self_secret_1"));
        assert_eq!(n.self_node.weight, 2);
        assert_eq!(n.self_node.max_disk_usage_percent, 85);
        assert_eq!(n.self_node.replicas.len(), 1);
        assert_eq!(n.self_node.replicas[0].address, "10.0.0.11:24700");
        assert_eq!(n.placement, PlacementKind::FillLocalFirst);
        assert_eq!(n.on_node_error, OnNodeError::Fail);
        assert_eq!(n.timeout_ms, 1500);
        assert_eq!(n.health_interval_ms, 2000);
        assert_eq!(n.remote_shards.len(), 1);

        let s2 = &n.remote_shards[0];
        assert_eq!(s2.id, "node-2");
        assert_eq!(s2.primary.address, "10.0.0.2:24701");
        assert_eq!(s2.primary.auth, NodeAuth::Secret("secret_2".into()));
        assert_eq!(s2.primary.max_disk_usage_percent, 92);
        assert!(s2.primary.tls.enabled);
        assert_eq!(
            s2.primary.tls.ca_path.as_deref(),
            Some(Path::new("/etc/coordinator/certs/ca.pem"))
        );
        assert_eq!(s2.replicas.len(), 1);
        assert_eq!(
            s2.replicas[0].auth,
            NodeAuth::UserPassword {
                user: "cluster".into(),
                password: Some("pw21".into()),
            }
        );
    }

    #[test]
    fn replication_config_and_replica_role_parse_and_validate() {
        use coordinator_replication::{
            AckLevel, NodeRoleKind, OnSyncTimeout, ReadPreference, ReplicationMode,
        };
        let primary_cfg = parse_text(
            "<coordinator>
               <cluster>
                 <self>
                   <id>node-1</id>
                   <secret>sec-1</secret>
                   <role>primary</role>
                   <replicas>
                     <replica>
                       <id>node-1-r1</id>
                       <address>10.0.0.11:24700</address>
                       <secret>sec-1-r1</secret>
                     </replica>
                   </replicas>
                 </self>
                 <defaults>
                   <replication>
                     <mode>semi_sync</mode>
                     <min_sync_replicas>2</min_sync_replicas>
                     <ack_level>received</ack_level>
                     <sync_timeout_ms>1500</sync_timeout_ms>
                     <on_sync_timeout>degrade_to_async</on_sync_timeout>
                     <read_preference>prefer_replica</read_preference>
                     <max_replication_lag_ms>1200</max_replication_lag_ms>
                     <allow_stale_fallback>false</allow_stale_fallback>
                     <max_log_bytes>1048576</max_log_bytes>
                     <log_retention_sec>3600</log_retention_sec>
                     <pin_max_bytes>65536</pin_max_bytes>
                     <max_bootstrap_bytes_per_sec>50000000</max_bootstrap_bytes_per_sec>
                     <max_inflight_entries>8</max_inflight_entries>
                   </replication>
                 </defaults>
               </cluster>
             </coordinator>",
        )
        .unwrap();
        assert_eq!(primary_cfg.cluster.self_node.role, NodeRoleKind::Primary);
        assert!(primary_cfg.cluster.has_replication());
        let r = &primary_cfg.cluster.replication;
        assert_eq!(r.mode, ReplicationMode::SemiSync);
        assert_eq!(r.min_sync_replicas, 2);
        assert_eq!(r.ack_level, AckLevel::Received);
        assert_eq!(r.sync_timeout_ms, 1500);
        assert_eq!(r.on_sync_timeout, OnSyncTimeout::DegradeToAsync);
        assert_eq!(r.read_preference, ReadPreference::PreferReplica);
        assert_eq!(r.max_replication_lag_ms, 1200);
        assert!(!r.allow_stale_fallback);
        assert_eq!(r.max_log_bytes, 1_048_576);
        assert_eq!(r.log_retention_sec, 3600);
        assert_eq!(r.pin_max_bytes, 65_536);
        assert_eq!(r.max_bootstrap_bytes_per_sec, 50_000_000);
        assert_eq!(r.max_inflight_entries, 8);

        let replica_cfg = parse_text(
            "<coordinator>
               <cluster>
                 <self>
                   <id>node-1-r1</id>
                   <secret>sec-1-r1</secret>
                   <role>replica</role>
                   <replica_of>node-1</replica_of>
                 </self>
               </cluster>
             </coordinator>",
        )
        .unwrap();
        assert_eq!(replica_cfg.cluster.self_node.role, NodeRoleKind::Replica);
        assert_eq!(
            replica_cfg.cluster.self_node.replica_of.as_deref(),
            Some("node-1")
        );
        assert!(replica_cfg.cluster.has_replication());
        assert!(!replica_cfg.cluster.has_cluster_nodes());

        for bad in [
            "<coordinator><cluster><self><role>standby</role></self></cluster></coordinator>",
            "<coordinator><cluster><self><role>replica</role><replicas><replica><address>10.0.0.2:24700</address></replica></replicas></self></cluster></coordinator>",
            "<coordinator><cluster><defaults><replication><mode>sync</mode></replication></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><replication><sync_timeout_ms>10</sync_timeout_ms></replication></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><replication><read_preference>random</read_preference></replication></defaults></cluster></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }

    #[test]
    fn invalid_cluster_sections_are_rejected() {
        for bad in [
            "<coordinator><cluster><defaults><max_disk_usage_percent>0</max_disk_usage_percent></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><max_disk_usage_percent>100</max_disk_usage_percent></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><placement>round_robin</placement></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><on_node_error>ignore</on_node_error></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><timeout_ms>10</timeout_ms></defaults></cluster></coordinator>",
            "<coordinator><cluster><defaults><health_interval_ms>100</health_interval_ms></defaults></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><id>no-addr</id></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><address>10.0.0.2:24700</address><secret>s</secret><user>u</user></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><address>10.0.0.2:24700</address><tls><ca>ca.pem</ca></tls></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><self><id>dup</id></self><nodes><node><id>dup</id><address>10.0.0.2:24700</address></node><node><id>dup</id><address>10.0.0.2:24700</address></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><self><id>node-1</id><address>10.0.0.1:24700</address></self><nodes><node><id>node-1</id><address>10.0.0.2:24700</address></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><self><id>node-1</id></self><nodes><node><id>node-2</id><address>10.0.0.2:24700</address><replicas><replica><id>node-1</id><address>10.0.0.3:24700</address></replica></replicas></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><id>dup</id><address>10.0.0.2:24700</address></node><node><id>dup</id><address>10.0.0.3:24700</address></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><address>10.0.0.2:0</address></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><node><address>10.0.0.2:24700</address></node></cluster></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }

    #[test]
    fn consensus_section_and_self_address_parse_and_validate() {
        let cfg = parse_text(
            "<coordinator>
               <cluster>
                 <self>
                   <id>node-1</id>
                   <address>10.0.0.1:24700</address>
                   <secret>sec-1</secret>
                 </self>
                 <consensus>
                   <election_timeout_min_ms>200</election_timeout_min_ms>
                   <election_timeout_max_ms>450</election_timeout_max_ms>
                   <heartbeat_interval_ms>75</heartbeat_interval_ms>
                   <failover_timeout_ms>3000</failover_timeout_ms>
                   <max_voters>3</max_voters>
                   <auto_failover>false</auto_failover>
                   <snapshot_threshold_logs>250</snapshot_threshold_logs>
                   <rpc_timeout_ms>4000</rpc_timeout_ms>
                 </consensus>
               </cluster>
             </coordinator>",
        )
        .unwrap();
        assert!(cfg.cluster.configured);
        assert!(cfg.cluster.has_metastore());
        assert_eq!(
            cfg.cluster.self_node.address.as_deref(),
            Some("10.0.0.1:24700")
        );
        assert_eq!(cfg.cluster.consensus.election_timeout_min_ms, 200);
        assert_eq!(cfg.cluster.consensus.election_timeout_max_ms, 450);
        assert_eq!(cfg.cluster.consensus.heartbeat_interval_ms, 75);
        assert_eq!(cfg.cluster.consensus.failover_timeout_ms, 3000);
        assert_eq!(cfg.cluster.consensus.max_voters, 3);
        assert!(!cfg.cluster.consensus.auto_failover);
        assert_eq!(cfg.cluster.consensus.snapshot_threshold_logs, 250);
        assert_eq!(cfg.cluster.consensus.rpc_timeout_ms, 4000);

        for bad in [
            "<coordinator><cluster><consensus><election_timeout_min_ms>500</election_timeout_min_ms><election_timeout_max_ms>400</election_timeout_max_ms></consensus></cluster></coordinator>",
            "<coordinator><cluster><consensus><max_voters>0</max_voters></consensus></cluster></coordinator>",
            "<coordinator><cluster><consensus><failover_timeout_ms>100</failover_timeout_ms></consensus></cluster></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }

    #[test]
    fn secret_file_reads_trimmed_secrets_and_enforces_mutual_exclusion() {
        let dir = tempfile::tempdir().unwrap();
        let secret_dir = dir.path().join("secrets");
        std::fs::create_dir_all(&secret_dir).unwrap();
        std::fs::write(secret_dir.join("shared.key"), "  s3cr&t<\"val\">! \n").unwrap();
        std::fs::write(secret_dir.join("empty.key"), "   \n\t ").unwrap();
        let cfg_path = dir.path().join("config.xml");

        let cfg = parse_file_with_env(
            "<coordinator>\
               <cluster>\
                 <self>\
                   <id>node-0</id>\
                   <secret_file>secrets/shared.key</secret_file>\
                 </self>\
                 <nodes>\
                   <node>\
                     <id>node-1</id>\
                     <address>10.0.0.2:24700</address>\
                     <secret_file>secrets/shared.key</secret_file>\
                     <replicas>\
                       <replica>\
                         <id>node-1-r1</id>\
                         <address>10.0.0.3:24700</address>\
                         <secret_file>secrets/shared.key</secret_file>\
                       </replica>\
                     </replicas>\
                   </node>\
                 </nodes>\
               </cluster>\
             </coordinator>",
            &cfg_path,
            &|_| None,
        )
        .unwrap();

        assert_eq!(
            cfg.cluster.self_node.secret.as_deref(),
            Some("s3cr&t<\"val\">!")
        );
        assert_eq!(
            cfg.cluster.remote_shards[0].primary.auth,
            NodeAuth::Secret("s3cr&t<\"val\">!".into())
        );
        assert_eq!(
            cfg.cluster.remote_shards[0].replicas[0].auth,
            NodeAuth::Secret("s3cr&t<\"val\">!".into())
        );

        let missing = parse_file_with_env(
            "<coordinator><cluster><self><id>n</id><secret_file>secrets/missing.key</secret_file></self></cluster></coordinator>",
            &cfg_path,
            &|_| None,
        )
        .unwrap_err();
        assert_eq!(missing.error_code(), ErrorCode::IoError);

        let empty = parse_file_with_env(
            "<coordinator><cluster><self><id>n</id><secret_file>secrets/empty.key</secret_file></self></cluster></coordinator>",
            &cfg_path,
            &|_| None,
        )
        .unwrap_err();
        assert_eq!(empty.error_code(), ErrorCode::ConfigurationError);

        for invalid in [
            "<coordinator><cluster><self><secret>a</secret><secret_file>secrets/shared.key</secret_file></self></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><address>10.0.0.2:24700</address><secret>a</secret><secret_file>secrets/shared.key</secret_file></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><address>10.0.0.2:24700</address><secret_file>secrets/shared.key</secret_file><user>u</user></node></nodes></cluster></coordinator>",
        ] {
            let err = parse_file_with_env(invalid, &cfg_path, &|_| None).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{invalid}");
        }
    }

    #[test]
    fn self_id_and_address_expand_env_vars_and_exclude_self_from_shared_nodes() {
        let env = |key: &str| match key {
            "POD_NAME" => Some("coordinatordb-1".to_owned()),
            "EMPTY_VAR" => Some("   ".to_owned()),
            _ => None,
        };

        let cfg = parse_text_with_env(
            "<coordinator>\
               <cluster>\
                 <self>\
                   <id>${POD_NAME}</id>\
                   <address>${POD_NAME}.coordinatordb-headless.default.svc.cluster.local:24700</address>\
                   <secret>${POD_NAME}</secret>\
                   <role>primary</role>\
                 </self>\
                 <nodes>\
                   <node>\
                     <id>coordinatordb-0</id>\
                     <address>coordinatordb-0.coordinatordb-headless.default.svc.cluster.local:24700</address>\
                     <secret>peer-sec</secret>\
                   </node>\
                   <node>\
                     <id>coordinatordb-1</id>\
                     <address>coordinatordb-1.coordinatordb-headless.default.svc.cluster.local:24700</address>\
                     <secret>peer-sec</secret>\
                     <replicas>\
                       <replica>\
                         <id>coordinatordb-1-r1</id>\
                         <address>10.0.0.11:24700</address>\
                       </replica>\
                     </replicas>\
                   </node>\
                   <node>\
                     <id>coordinatordb-2</id>\
                     <address>coordinatordb-2.coordinatordb-headless.default.svc.cluster.local:24700</address>\
                     <secret>peer-sec</secret>\
                   </node>\
                 </nodes>\
               </cluster>\
             </coordinator>",
            &env,
        )
        .unwrap();

        assert_eq!(cfg.cluster.self_node.id, "coordinatordb-1");
        assert_eq!(
            cfg.cluster.self_node.address.as_deref(),
            Some("coordinatordb-1.coordinatordb-headless.default.svc.cluster.local:24700")
        );
        // Secrets are never environment-expanded.
        assert_eq!(cfg.cluster.self_node.secret.as_deref(), Some("${POD_NAME}"));
        assert_eq!(cfg.cluster.self_node.replicas.len(), 1);
        assert_eq!(cfg.cluster.self_node.replicas[0].id, "coordinatordb-1-r1");
        let remote_ids: Vec<&str> = cfg
            .cluster
            .remote_shards
            .iter()
            .map(|shard| shard.id.as_str())
            .collect();
        assert_eq!(remote_ids, ["coordinatordb-0", "coordinatordb-2"]);

        // Adopting missing <self><address> from the self-matching <node> entry.
        let adopted = parse_text_with_env(
            "<coordinator>\
               <cluster>\
                 <self><id>${POD_NAME}</id></self>\
                 <nodes>\
                   <node><id>coordinatordb-1</id><address>10.0.0.2:24700</address></node>\
                 </nodes>\
               </cluster>\
             </coordinator>",
            &env,
        )
        .unwrap();
        assert_eq!(
            adopted.cluster.self_node.address.as_deref(),
            Some("10.0.0.2:24700")
        );
        assert!(adopted.cluster.remote_shards.is_empty());

        for bad in [
            "<coordinator><cluster><self><id>${UNSET}</id></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>${EMPTY_VAR}</id></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>${POD_NAME</id></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>${}</id></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>${123}</id></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>${FOO-BAR}</id></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>n1</id><address>${UNSET}:24700</address></self></cluster></coordinator>",
            "<coordinator><cluster><self><id>coordinatordb-1</id><replicas><replica><id>r1</id><address>10.0.0.10:24700</address></replica></replicas></self><nodes><node><id>coordinatordb-1</id><address>10.0.0.2:24700</address><replicas><replica><id>r2</id><address>10.0.0.11:24700</address></replica></replicas></node></nodes></cluster></coordinator>",
        ] {
            let err = parse_text_with_env(bad, &env).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }
}
