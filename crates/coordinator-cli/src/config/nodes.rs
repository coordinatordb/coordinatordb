/*!
 * Scalable object-based `<cluster>` XML configuration parser.
 *
 * Parses `<self>` (local node identity, personal `<secret>`, and local `<replicas>`),
 * `<defaults>` (cluster-wide placement, disk threshold, error policy, and timeouts),
 * and `<nodes>` containing repeatable `<node>` entries (each with its own `<address>`,
 * personal `<secret>` or `<user>`/`<password>`, nested `<tls>`, overrides, and `<replicas>`).
 */

use super::{DEFAULT_PORT, File, name, parse_bool};
use crate::CliResult;
use coordinator_cluster::{
    ClusterConfig, NodeAuth, NodeEndpoint, NodeTls, OnNodeError, PlacementKind, RemoteShardConfig,
    SelfNodeConfig,
};
use roxmltree::Node;
use std::collections::BTreeSet;

struct ClusterDefaults {
    max_disk_usage_percent: u8,
    placement: PlacementKind,
    on_node_error: OnNodeError,
    timeout_ms: u64,
    health_interval_ms: u64,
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
        }
    }
}

impl<'a, 'input> File<'a, 'input> {
    /** Validate `<cluster>` and build its [`ClusterConfig`]. */
    pub(super) fn cluster(&self, section: Node<'a, 'input>) -> CliResult<ClusterConfig> {
        self.no_attributes(section)?;
        let mut self_el = None;
        let mut defaults_el = None;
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

        let mut seen_ids = BTreeSet::new();
        let self_node = match self_el {
            Some(el) => self.parse_self_node(el, &defaults, &mut seen_ids)?,
            None => {
                let mut s = SelfNodeConfig::default();
                s.max_disk_usage_percent = defaults.max_disk_usage_percent;
                seen_ids.insert(s.id.clone());
                s
            }
        };

        let mut remote_shards = Vec::new();
        if let Some(el) = nodes_el {
            self.no_attributes(el)?;
            for node_el in self.elements(el)? {
                if node_el.tag_name().name() != "node" {
                    return Err(self.invalid(
                        node_el,
                        format_args!("expected <node> inside <nodes>, not <{}>", name(node_el)),
                    ));
                }
                remote_shards.push(self.parse_remote_shard(node_el, &defaults, &mut seen_ids)?);
            }
        }

        Ok(ClusterConfig {
            self_node,
            max_disk_usage_percent: defaults.max_disk_usage_percent,
            placement: defaults.placement,
            on_node_error: defaults.on_node_error,
            timeout_ms: defaults.timeout_ms,
            health_interval_ms: defaults.health_interval_ms,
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
        seen_ids: &mut BTreeSet<String>,
    ) -> CliResult<SelfNodeConfig> {
        self.no_attributes(el)?;
        let mut config = SelfNodeConfig {
            max_disk_usage_percent: defaults.max_disk_usage_percent,
            ..SelfNodeConfig::default()
        };
        let mut seen = BTreeSet::new();
        let mut replicas_el = None;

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
                    config.id = value.to_owned();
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

        if !seen_ids.insert(config.id.clone()) {
            return Err(self.invalid(el, format_args!("duplicate node <id> \"{}\"", config.id)));
        }
        if let Some(rep_el) = replicas_el {
            config.replicas = self.parse_replicas(rep_el, defaults, seen_ids)?;
        }
        Ok(config)
    }

    fn parse_remote_shard(
        &self,
        el: Node<'a, 'input>,
        defaults: &ClusterDefaults,
        seen_ids: &mut BTreeSet<String>,
    ) -> CliResult<RemoteShardConfig> {
        let (primary, replicas_el) = self.parse_endpoint(el, defaults, true, seen_ids)?;
        let replicas = match replicas_el {
            Some(rep_el) => self.parse_replicas(rep_el, defaults, seen_ids)?,
            None => Vec::new(),
        };
        Ok(RemoteShardConfig {
            id: primary.id.clone(),
            primary,
            replicas,
        })
    }

    fn parse_replicas(
        &self,
        el: Node<'a, 'input>,
        defaults: &ClusterDefaults,
        seen_ids: &mut BTreeSet<String>,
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
            let (endpoint, _) = self.parse_endpoint(child, defaults, false, seen_ids)?;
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
        seen_ids: &mut BTreeSet<String>,
    ) -> CliResult<(NodeEndpoint, Option<Node<'a, 'input>>)> {
        self.no_attributes(el)?;
        let container_tag = el.tag_name().name();
        let mut id: Option<String> = None;
        let mut address: Option<String> = None;
        let mut secret: Option<String> = None;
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
        if secret.is_some() && (user.is_some() || password.is_some()) {
            return Err(self.invalid(
                el,
                format_args!("<{container_tag}> cannot combine <secret> with <user> or <password>"),
            ));
        }
        if password.is_some() && user.is_none() {
            return Err(self.invalid(
                el,
                format_args!("<{container_tag}> with <password> also requires <user>"),
            ));
        }

        let auth = match (secret, user) {
            (Some(s), _) => NodeAuth::Secret(s),
            (None, Some(u)) => NodeAuth::UserPassword { user: u, password },
            (None, None) => NodeAuth::Anonymous,
        };
        let resolved_id = id.unwrap_or_else(|| address.clone());
        if !seen_ids.insert(resolved_id.clone()) {
            return Err(self.invalid(el, format_args!("duplicate node <id> \"{resolved_id}\"")));
        }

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
    value
        .parse::<u64>()
        .ok()
        .filter(|&ms| ms >= 100)
        .ok_or_else(|| {
            file.invalid(
                option,
                format_args!("<timeout_ms> must be an integer of at least 100, not \"{value}\""),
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
    use crate::config::tests::parse_text;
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
            "<coordinator><cluster><self><id>dup</id></self><nodes><node><id>dup</id><address>10.0.0.2:24700</address></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><nodes><node><address>10.0.0.2:0</address></node></nodes></cluster></coordinator>",
            "<coordinator><cluster><node><address>10.0.0.2:24700</address></node></cluster></coordinator>",
        ] {
            let err = parse_text(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::ConfigurationError, "{bad}");
        }
    }
}
