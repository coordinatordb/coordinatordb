/*! `<connections>` XML configuration parser for named external AWS S3 and Cloudflare R2 connections. */

use super::{File, parse_bool, parse_count, parse_size};
use crate::CliResult;
use coordinator_files::{
    ObjectConnectionCommon, ObjectConnectionConfig, ObjectConnectionKind, R2ConnectionConfig,
    R2Jurisdiction, S3ConnectionConfig,
};
use roxmltree::Node;
use std::collections::BTreeSet;

impl<'a, 'input> File<'a, 'input> {
    /**
     * Parse `<connections>` containing zero or more `<connection>` entries for `s3()` / `r2()`.
     *
     * # Errors
     *
     * Returns `CONFIGURATION_ERROR` with exact file line/column on unknown/repeated tags,
     * attributes, missing required fields, or incompatible S3/R2 parameters.
     */
    pub(super) fn connections(
        &self,
        section: Node<'a, 'input>,
    ) -> CliResult<Vec<ObjectConnectionConfig>> {
        self.no_attributes(section)?;
        let mut out = Vec::new();
        for conn in self.elements(section)? {
            if conn.tag_name().name() != "connection" {
                return Err(self.invalid(
                    conn,
                    format_args!(
                        "unknown element <{}> in <connections> (expected <connection>)",
                        conn.tag_name().name()
                    ),
                ));
            }
            out.push(self.parse_one_connection(conn)?);
        }
        Ok(out)
    }

    fn parse_one_connection(&self, conn: Node<'a, 'input>) -> CliResult<ObjectConnectionConfig> {
        self.no_attributes(conn)?;
        let mut seen = BTreeSet::new();
        let mut name: Option<String> = None;
        let mut kind_str: Option<String> = None;
        let mut region: Option<String> = None;
        let mut endpoint: Option<String> = None;
        let mut force_path_style: Option<bool> = None;
        let mut allow_http: Option<bool> = None;
        let mut account_id: Option<String> = None;
        let mut jurisdiction: Option<R2Jurisdiction> = None;
        let mut common = ObjectConnectionCommon::default();

        for child in self.elements(conn)? {
            let key = child.tag_name().name();
            if !seen.insert(key) {
                return Err(
                    self.invalid(child, format_args!("<{key}> is repeated in <connection>"))
                );
            }
            let value = self.value(child)?;
            match key {
                "name" => name = Some(value.to_string()),
                "type" => kind_str = Some(value.to_ascii_lowercase()),
                "bucket" => common.bucket = value.to_string(),
                "prefix" => common.prefix = value.to_string(),
                "access_key_id" => common.access_key_id = Some(value.to_string()),
                "secret_access_key" => common.secret_access_key = Some(value.to_string()),
                "session_token" => common.session_token = Some(value.to_string()),
                "credentials_from_env" => {
                    common.credentials_from_env = parse_bool(self, child, value)?;
                }
                "read_only" => {
                    common.read_only = parse_bool(self, child, value)?;
                }
                "multipart_chunk_size" => {
                    common.multipart_chunk_size = parse_size(value).ok_or_else(|| {
                        self.invalid(
                            child,
                            format_args!(
                                "<multipart_chunk_size> must be a byte size, not {value:?}"
                            ),
                        )
                    })?;
                }
                "max_concurrency" => {
                    common.max_concurrency = parse_count(value).ok_or_else(|| {
                        self.invalid(
                            child,
                            format_args!(
                                "<max_concurrency> must be a positive integer, not {value:?}"
                            ),
                        )
                    })?;
                }
                "request_timeout_ms" => {
                    common.request_timeout_ms = value.parse::<u64>().map_err(|_| {
                        self.invalid(
                            child,
                            format_args!(
                                "<request_timeout_ms> must be a non-negative integer, not {value:?}"
                            ),
                        )
                    })?;
                }
                "max_retries" => {
                    common.max_retries = value.parse::<usize>().map_err(|_| {
                        self.invalid(
                            child,
                            format_args!(
                                "<max_retries> must be a non-negative integer, not {value:?}"
                            ),
                        )
                    })?;
                }
                "region" => region = Some(value.to_string()),
                "endpoint" => endpoint = Some(value.to_string()),
                "force_path_style" => {
                    force_path_style = Some(parse_bool(self, child, value)?);
                }
                "allow_http" => {
                    allow_http = Some(parse_bool(self, child, value)?);
                }
                "account_id" => account_id = Some(value.to_string()),
                "jurisdiction" => {
                    jurisdiction = Some(R2Jurisdiction::from_name(value).ok_or_else(|| {
                        self.invalid(
                            child,
                            format_args!(
                                "<jurisdiction> must be default, eu, or fedramp, not {value:?}"
                            ),
                        )
                    })?);
                }
                _ => {
                    return Err(self.invalid(
                        child,
                        format_args!("unknown setting <{key}> in <connection>"),
                    ));
                }
            }
        }

        let conn_name = name
            .filter(|n| !n.is_empty())
            .ok_or_else(|| self.invalid(conn, format_args!("<connection> requires <name>")))?;
        let conn_type = kind_str
            .as_deref()
            .ok_or_else(|| self.invalid(conn, format_args!("<connection> requires <type>")))?;

        let kind = match conn_type {
            "s3" => {
                if account_id.is_some() || jurisdiction.is_some() {
                    return Err(self.invalid(
                        conn,
                        format_args!(
                            "S3 connection '{conn_name}' does not accept <account_id> or <jurisdiction> (use <type>r2</type>)"
                        ),
                    ));
                }
                if common.bucket.is_empty() {
                    return Err(self.invalid(
                        conn,
                        format_args!("S3 connection '{conn_name}' requires <bucket>"),
                    ));
                }
                ObjectConnectionKind::S3(S3ConnectionConfig {
                    region: region.unwrap_or_else(|| "us-east-1".to_string()),
                    endpoint,
                    force_path_style: force_path_style.unwrap_or(false),
                    allow_http: allow_http.unwrap_or(false),
                    common,
                })
            }
            "r2" => {
                if region.is_some() || force_path_style.is_some() {
                    return Err(self.invalid(
                        conn,
                        format_args!(
                            "R2 connection '{conn_name}' automatically sets region='auto' and path-style addressing"
                        ),
                    ));
                }
                if common.bucket.is_empty() {
                    return Err(self.invalid(
                        conn,
                        format_args!("R2 connection '{conn_name}' requires <bucket>"),
                    ));
                }
                let account_id = account_id.unwrap_or_default();
                if account_id.is_empty() && endpoint.is_none() {
                    return Err(self.invalid(
                        conn,
                        format_args!(
                            "R2 connection '{conn_name}' requires <account_id> (or custom <endpoint>)"
                        ),
                    ));
                }
                ObjectConnectionKind::R2(R2ConnectionConfig {
                    account_id,
                    jurisdiction: jurisdiction.unwrap_or_default(),
                    endpoint,
                    allow_http: allow_http.unwrap_or(false),
                    common,
                })
            }
            other => {
                return Err(self.invalid(
                    conn,
                    format_args!("unknown connection <type> \"{other}\" (expected s3 or r2)"),
                ));
            }
        };

        Ok(ObjectConnectionConfig {
            name: conn_name,
            kind,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::parse;
    use coordinator_files::{ObjectConnectionKind, R2Jurisdiction};
    use std::path::Path;

    #[test]
    fn parses_s3_and_r2_connections_and_redacts_debug() {
        let xml = r#"
            <coordinator>
              <connections>
                <connection>
                  <name>analytics_r2</name>
                  <type>r2</type>
                  <account_id>0123456789abcdef0123456789abcdef</account_id>
                  <jurisdiction>eu</jurisdiction>
                  <bucket>company-lake</bucket>
                  <prefix>raw/events</prefix>
                  <access_key_id>AKIA_TEST</access_key_id>
                  <secret_access_key>SUPER_SECRET_VALUE</secret_access_key>
                  <read_only>true</read_only>
                  <multipart_chunk_size>16M</multipart_chunk_size>
                  <max_concurrency>4</max_concurrency>
                </connection>
                <connection>
                  <name>logs_s3</name>
                  <type>s3</type>
                  <region>eu-central-1</region>
                  <endpoint>http://127.0.0.1:9000</endpoint>
                  <force_path_style>true</force_path_style>
                  <allow_http>true</allow_http>
                  <bucket>logs</bucket>
                  <credentials_from_env>true</credentials_from_env>
                </connection>
              </connections>
            </coordinator>
        "#;
        let cfg = parse(xml, Path::new("/etc/coordinator/config.xml")).unwrap();
        assert_eq!(cfg.storage.layout.connections.len(), 2);

        let r2 = &cfg.storage.layout.connections[0];
        assert_eq!(r2.name, "analytics_r2");
        let debug_text = format!("{r2:?}");
        assert!(!debug_text.contains("SUPER_SECRET_VALUE"));
        assert!(!debug_text.contains("AKIA_TEST"));
        match &r2.kind {
            ObjectConnectionKind::R2(c) => {
                assert_eq!(c.jurisdiction, R2Jurisdiction::Eu);
                assert_eq!(c.common.bucket, "company-lake");
                assert_eq!(c.common.normalized_prefix(), "raw/events");
                assert!(c.common.read_only);
                assert_eq!(c.common.multipart_chunk_size, 16 << 20);
                assert_eq!(c.common.max_concurrency, 4);
            }
            _ => panic!("expected R2 connection"),
        }

        let s3 = &cfg.storage.layout.connections[1];
        assert_eq!(s3.name, "logs_s3");
        match &s3.kind {
            ObjectConnectionKind::S3(c) => {
                assert_eq!(c.region, "eu-central-1");
                assert!(c.force_path_style);
                assert!(c.allow_http);
                assert!(c.common.credentials_from_env);
            }
            _ => panic!("expected S3 connection"),
        }
    }

    #[test]
    fn rejects_invalid_connection_definitions() {
        let duplicate = r#"
            <coordinator><connections>
              <connection><name>a</name><type>s3</type><bucket>b</bucket></connection>
              <connection><name>a</name><type>s3</type><bucket>b</bucket></connection>
            </connections></coordinator>
        "#;
        assert!(parse(duplicate, Path::new("/etc/coordinator/config.xml")).is_err());

        let r2_with_region = r#"
            <coordinator><connections>
              <connection>
                <name>bad_r2</name><type>r2</type>
                <account_id>abc</account_id><region>us-east-1</region><bucket>b</bucket>
              </connection>
            </connections></coordinator>
        "#;
        assert!(parse(r2_with_region, Path::new("/etc/coordinator/config.xml")).is_err());
    }
}
