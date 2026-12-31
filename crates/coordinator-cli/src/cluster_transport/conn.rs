/*!
 * Persistent asynchronous native TCP/TLS client connection ([`NativeNodeConn`]) and
 * low-level socket, timeout, and wire status helpers.
 */

use super::NODE_AUTH_USER;
use crate::VERSION;
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, MIN_PROTOCOL_VERSION, PROTOCOL_VERSION, STATUS_ERROR,
    STATUS_OK, STATUS_STREAM_BLOCK, STATUS_STREAM_END, STATUS_STREAM_HEADER,
    decode_backup_shard_response, decode_error, decode_hello, decode_kill_backup_response,
    decode_node_status, decode_restore_shard_response, decode_result,
    decode_search_scatter_branch_header, decode_search_scatter_open,
    decode_search_term_stats_response, decode_stream_block, decode_stream_header,
    decode_table_stats, decode_tx_prepare_response, read_frame_with_limit_async,
    write_backup_shard_with_limit, write_dag_stage_scatter_with_limit,
    write_dag_stage_stream_with_limit, write_fetch_by_locator_with_limit,
    write_hello_v23_with_flags, write_hello_with_flags, write_insert_data, write_insert_end,
    write_insert_with_limit, write_kill_backup_with_limit, write_node_status,
    write_query_settings_with_limit, write_query_stream_settings_with_limit,
    write_query_stream_with_limit, write_query_with_limit, write_restore_shard_with_limit,
    write_search_release_snapshot_with_limit, write_search_scatter_with_limit,
    write_search_term_stats_with_limit, write_shard_insert_with_limit,
    write_shard_query_stream_with_limit, write_shard_query_with_limit,
    write_shuffle_abort_with_limit, write_shuffle_eof_with_limit, write_shuffle_prepare_with_limit,
    write_shuffle_push_with_limit, write_table_stats_with_limit, write_tx_abort_with_limit,
    write_tx_begin_with_limit, write_tx_commit_with_limit, write_tx_insert_with_limit,
    write_tx_prepare_with_limit, write_tx_query_stream_with_limit, write_tx_query_with_limit,
    write_tx_savepoint_with_limit,
};
use crate::tls::{self, AsyncClientStream, ClientStream, TlsClientCache};
use coordinator::{DataType, Error, ErrorCode, QueryResult, TableStatsSnapshot};
use coordinator_cluster::{
    DagStageScatterRequest, DagStageStreamRequest, FetchByLocatorRequest, FetchByLocatorResponse,
    NodeAuth, NodeEndpoint, NodeStatusInfo, SearchScatterBranchResult, SearchScatterRequest,
    SearchScatterResponse, SearchTermStatsRequest, SearchTermStatsResponse, ShardBackupRequest,
    ShardBackupResult, ShardRestoreRequest, ShardRestoreResult, ShufflePrepareRequest,
    TxSavepointOp,
};
use coordinator_columns::BlockSchema;
use coordinator_memory::MemoryTracker;
use coordinator_sql::{Setting, quote_identifier};
use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/** One persistent async native TCP/TLS session to a remote CoordinatorDB node. */
pub(super) struct NativeNodeConn {
    pub(super) stream: AsyncClientStream,
    pub(super) max_message_size: usize,
    pub(super) current_db: String,
    /** Set when the last RPC left the socket unusable (I/O error, EOF, or timeout). */
    pub(super) last_transport_broken: bool,
    /** Set when the last RPC failed with a stale-socket I/O/EOF error (never timeout or STATUS_ERROR). */
    pub(super) last_stale_retryable: bool,
    /** Set when the last RPC failed during `write_all` before the server could act on it. */
    pub(super) last_write_failed: bool,
}

/** Open a blocking TCP (and optional TLS) client stream to `endpoint` (used by replication sender). */
pub(crate) fn connect_endpoint_stream(endpoint: &NodeEndpoint) -> Result<ClientStream, Error> {
    let timeout = endpoint_timeout(endpoint);
    let label = format!("{} ({})", endpoint.id, endpoint.address);
    let socket = connect_with_timeout(&endpoint.address, timeout, &label)?;
    let _ = socket.set_nodelay(true);
    let _ = socket.set_read_timeout(Some(timeout));
    let _ = socket.set_write_timeout(Some(timeout));
    tls::connect_address(
        socket,
        &endpoint.address,
        endpoint.tls.enabled,
        endpoint.tls.ca_path.as_deref(),
    )
}

impl NativeNodeConn {
    pub(super) async fn connect_async(
        endpoint: &NodeEndpoint,
        tls_cache: &TlsClientCache,
    ) -> Result<Self, Error> {
        match Self::connect_async_with_version(endpoint, tls_cache, false).await {
            Ok(conn) => Ok(conn),
            Err(err)
                if err.error_code() == ErrorCode::ProtocolError
                    && MIN_PROTOCOL_VERSION < PROTOCOL_VERSION =>
            {
                // Transparent 1-step downgrade for legacy v23 (`0.1.49`) peers during rolling upgrades.
                Self::connect_async_with_version(endpoint, tls_cache, true).await
            }
            Err(err) => Err(err),
        }
    }

    async fn connect_async_with_version(
        endpoint: &NodeEndpoint,
        tls_cache: &TlsClientCache,
        use_legacy_v23: bool,
    ) -> Result<Self, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let socket = connect_tcp_async(&endpoint.address, timeout, &label).await?;
        let _ = socket.set_nodelay(true);
        let stream = tokio::time::timeout(
            timeout,
            tls::connect_address_async(
                socket,
                &endpoint.address,
                endpoint.tls.enabled,
                endpoint.tls.ca_path.as_deref(),
                tls_cache,
            ),
        )
        .await
        .map_err(|_| map_timeout_error(&label, "complete TLS handshake"))??;

        let mut conn = Self {
            stream,
            max_message_size: crate::protocol::MAX_FRAME,
            current_db: String::new(),
            last_transport_broken: false,
            last_stale_retryable: false,
            last_write_failed: false,
        };

        let (user, password): (&str, &str) = match &endpoint.auth {
            NodeAuth::Secret(secret) => (NODE_AUTH_USER, secret.as_str()),
            NodeAuth::UserPassword { user, password } => {
                (user.as_str(), password.as_deref().unwrap_or(""))
            }
            NodeAuth::Anonymous => ("default", ""),
        };
        let metadata = ClientMetadata {
            os_user: "",
            client_hostname: "",
            client_agent: "coordinator-node",
            client_revision: u64::from(if use_legacy_v23 { 23 } else { PROTOCOL_VERSION }),
        };
        let mut buf = Vec::with_capacity(128);
        let write_res = if use_legacy_v23 {
            write_hello_v23_with_flags(
                &mut buf,
                HELLO_FLAG_LOCAL_ONLY,
                "coordinator-node",
                VERSION,
                user,
                password,
                "default",
                metadata,
            )
        } else {
            write_hello_with_flags(
                &mut buf,
                HELLO_FLAG_LOCAL_ONLY,
                "coordinator-node",
                VERSION,
                user,
                password,
                "default",
                metadata,
            )
        };
        write_res.map_err(|e| map_io_error(e, &label, "encode HELLO"))?;
        conn.write_all_timed(&buf, timeout, &label, "send HELLO")
            .await?;

        let frame = conn
            .read_frame_timed(
                crate::protocol::MAX_FRAME,
                timeout,
                &label,
                "read HELLO response",
                "closed the connection during HELLO",
            )
            .await?;
        let body = unpack_status(&frame, &label)?;
        let hello = decode_hello(body).ok_or_else(|| {
            Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid HELLO response"),
            )
        })?;
        if !(MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&hello.protocol) {
            return Err(Error::new(
                ErrorCode::IncompatibleProtocolVersion,
                format!(
                    "node {label} speaks protocol version {} (supported {MIN_PROTOCOL_VERSION}..={PROTOCOL_VERSION})",
                    hello.protocol
                ),
            ));
        }

        if (hello.max_message_size as usize) < crate::protocol::MIN_FRAME {
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!(
                    "node {label} advertised invalid max_message_size {} (minimum {})",
                    hello.max_message_size,
                    crate::protocol::MIN_FRAME
                ),
            ));
        }
        const MAX_PEER_FRAME_CAP: usize = 256 * 1024 * 1024;
        conn.max_message_size = (hello.max_message_size as usize).min(MAX_PEER_FRAME_CAP);
        conn.current_db = hello.database.to_owned();
        Ok(conn)
    }

    async fn write_all_timed(
        &mut self,
        buf: &[u8],
        timeout: Duration,
        label: &str,
        action: &str,
    ) -> Result<(), Error> {
        self.last_transport_broken = false;
        self.last_stale_retryable = false;
        self.last_write_failed = false;
        let res = tokio::time::timeout(timeout, async {
            self.stream.write_all(buf).await?;
            self.stream.flush().await
        })
        .await;
        match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                self.last_transport_broken = true;
                self.last_stale_retryable = true;
                self.last_write_failed = true;
                Err(map_io_error(err, label, action))
            }
            Err(_) => {
                self.last_transport_broken = true;
                Err(map_timeout_error(label, action))
            }
        }
    }

    pub(super) async fn read_frame_timed(
        &mut self,
        max_message: usize,
        timeout: Duration,
        label: &str,
        action: &str,
        eof_msg: &str,
    ) -> Result<Vec<u8>, Error> {
        let res = tokio::time::timeout(
            timeout,
            read_frame_with_limit_async(&mut self.stream, max_message),
        )
        .await;
        match res {
            Ok(Ok(Some(frame))) => Ok(frame),
            Ok(Ok(None)) => {
                self.last_transport_broken = true;
                self.last_stale_retryable = true;
                Err(Error::new(
                    ErrorCode::IoError,
                    format!("node {label} {eof_msg}"),
                ))
            }
            Ok(Err(err)) => {
                let stale = matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                );
                let mapped = map_io_error(err, label, action);
                self.last_transport_broken = true;
                self.last_stale_retryable = stale && mapped.error_code() == ErrorCode::IoError;
                Err(mapped)
            }
            Err(_) => {
                self.last_transport_broken = true;
                Err(map_timeout_error(label, action))
            }
        }
    }

    /** Unpack a `STATUS_OK` / `STATUS_ERROR` frame, marking the socket unusable on framing/status corruption. */
    fn unpack_status<'a>(&mut self, frame: &'a [u8], label: &str) -> Result<&'a [u8], Error> {
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty response frame"),
            ));
        };
        match status {
            STATUS_OK => Ok(body),
            STATUS_ERROR => {
                let err = decode_status_error(body, label);
                if err.error_code() == ErrorCode::ProtocolError && decode_error(body).is_none() {
                    self.last_transport_broken = true;
                }
                Err(err)
            }
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unknown response status {other}"),
                ))
            }
        }
    }

    /** Mark the connection unusable if a peer response failed protocol decoding (not a clean `STATUS_ERROR`). */
    fn guard_wire_decode<T>(&mut self, frame: &[u8], res: Result<T, Error>) -> Result<T, Error> {
        if res.is_err() && frame.first().copied() != Some(STATUS_ERROR) {
            self.last_transport_broken = true;
        }
        res
    }

    pub(super) async fn probe_status_async(
        &mut self,
        endpoint: &NodeEndpoint,
    ) -> Result<NodeStatusInfo, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(8);
        write_node_status(&mut buf).map_err(|e| map_io_error(e, &label, "encode node status"))?;
        self.write_all_timed(&buf, timeout, &label, "send node status probe")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read node status probe",
                "closed the connection during status probe",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(payload) = decode_node_status(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid node status response"),
            ));
        };
        let mut epoch = 0u64;
        let mut applied_lsn = 0u64;
        let mut lag_ms = 0u64;
        let mut replication_state = String::new();
        let mut protocol_version = 0u32;
        let mut min_cluster_version = String::new();
        let mut max_cluster_version = String::new();
        for (k, v) in &payload.extra {
            match k.as_str() {
                "shard_epoch" => {
                    if let Ok(parsed) = v.parse::<u64>() {
                        epoch = parsed;
                    }
                }
                "applied_lsn" => {
                    if let Ok(parsed) = v.parse::<u64>() {
                        applied_lsn = parsed;
                    }
                }
                "lag_ms" => {
                    if let Ok(parsed) = v.parse::<u64>() {
                        lag_ms = parsed;
                    }
                }
                "replication_state" => replication_state = v.clone(),
                "protocol_version" => {
                    if let Ok(parsed) = v.parse::<u32>() {
                        protocol_version = parsed;
                    }
                }
                "min_cluster_version" => min_cluster_version = v.clone(),
                "max_cluster_version" => max_cluster_version = v.clone(),
                _ => {}
            }
        }
        Ok(NodeStatusInfo {
            free_bytes: payload.free_bytes,
            total_bytes: payload.total_bytes,
            readonly: payload.readonly,
            draining: payload.draining,
            node_id: payload.node_id,
            server_version: payload.server_version,
            epoch,
            applied_lsn,
            lag_ms,
            replication_state,
            protocol_version,
            min_cluster_version,
            max_cluster_version,
        })
    }

    /** Decode a `STATUS_ERROR` frame body, marking the socket broken if the payload is malformed. */
    fn unpack_stream_error(&mut self, body: &[u8], label: &str) -> Error {
        if decode_error(body).is_none() {
            self.last_transport_broken = true;
        }
        decode_status_error(body, label)
    }

    pub(super) async fn ensure_database_async(
        &mut self,
        db: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        // Database names are case-sensitive in the catalog; never treat `"app"` and `"App"` as equal.
        if self.current_db == db {
            return Ok(());
        }
        let sql = format!("USE {}", quote_identifier(db));
        self.query_async(&sql, &[], None, endpoint).await?;
        self.current_db = db.to_owned();
        Ok(())
    }

    pub(super) async fn query_async(
        &mut self,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<QueryResult, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(sql.len() + 48);
        if identity.is_some() {
            write_shard_query_with_limit(&mut buf, sql, settings, identity, self.max_message_size)
        } else if settings.is_empty() {
            write_query_with_limit(&mut buf, sql, self.max_message_size)
        } else {
            write_query_settings_with_limit(&mut buf, sql, settings, self.max_message_size)
        }
        .map_err(|e| map_io_error(e, &label, "encode query"))?;
        self.write_all_timed(&buf, timeout, &label, "send query")
            .await?;

        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read query response",
                "closed the connection during query",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(decoded) = decode_result(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an invalid query result"),
            ));
        };
        let columns: Vec<String> = decoded.columns.iter().map(|s| (*s).to_owned()).collect();
        let types = decoded.types.clone();
        let mut rows = Vec::with_capacity(decoded.row_count);
        let mut cursor = decoded.rows();
        let mut row = Vec::new();
        while cursor.next_into(&mut row) {
            rows.push(std::mem::take(&mut row));
        }
        Ok(QueryResult {
            columns,
            types,
            rows,
        })
    }

    pub(super) async fn begin_query_stream_async(
        &mut self,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(sql.len() + 48);
        if identity.is_some() {
            write_shard_query_stream_with_limit(
                &mut buf,
                sql,
                settings,
                identity,
                self.max_message_size,
            )
        } else if settings.is_empty() {
            write_query_stream_with_limit(&mut buf, sql, self.max_message_size)
        } else {
            write_query_stream_settings_with_limit(&mut buf, sql, settings, self.max_message_size)
        }
        .map_err(|e| map_io_error(e, &label, "encode stream query"))?;
        self.write_all_timed(&buf, timeout, &label, "send stream query")
            .await?;

        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read stream header",
                "closed the connection during stream header",
            )
            .await?;
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent an empty stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some(header) => Ok(header),
                None => {
                    self.last_transport_broken = true;
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent an invalid stream header"),
                    ))
                }
            },
            STATUS_ERROR => Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected stream header status {other}"),
                ))
            }
        }
    }

    pub(super) async fn begin_insert_async(
        &mut self,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(prefix.len() + format.len() + 64);
        if identity.is_some() {
            write_shard_insert_with_limit(
                &mut buf,
                prefix,
                format,
                settings,
                identity,
                self.max_message_size,
            )
            .map_err(|e| map_io_error(e, &label, "encode shard streaming INSERT"))?;
        } else {
            write_insert_with_limit(&mut buf, prefix, format, settings, self.max_message_size)
                .map_err(|e| map_io_error(e, &label, "encode streaming INSERT"))?;
        }
        self.write_all_timed(&buf, timeout, &label, "begin streaming INSERT")
            .await
    }

    pub(super) async fn send_insert_data_async(
        &mut self,
        data: &[u8],
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        if data.is_empty() {
            return Ok(());
        }
        let max_chunk = self.max_message_size.saturating_sub(1).max(1);
        let mut buf = Vec::new();
        for chunk in data.chunks(max_chunk) {
            buf.clear();
            write_insert_data(&mut buf, chunk, self.max_message_size)
                .map_err(|e| map_io_error(e, label, "encode INSERT data"))?;
            self.write_all_timed(&buf, timeout, label, "send INSERT data")
                .await?;
        }
        Ok(())
    }

    pub(super) async fn finish_insert_async(
        &mut self,
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(8);
        write_insert_end(&mut buf, self.max_message_size)
            .map_err(|e| map_io_error(e, label, "encode INSERT end"))?;
        self.write_all_timed(&buf, timeout, label, "finish INSERT")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                label,
                "read INSERT response",
                "closed the connection during INSERT",
            )
            .await?;
        let _ = self.unpack_status(&frame, label)?;
        Ok(())
    }

    pub(super) async fn table_stats_async(
        &mut self,
        db: &str,
        table: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<Option<TableStatsSnapshot>, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(db.len() + table.len() + 16);
        write_table_stats_with_limit(&mut buf, db, table, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode table stats request"))?;
        self.write_all_timed(&buf, timeout, &label, "send table stats request")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read table stats response",
                "closed connection during table stats",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(stats) = decode_table_stats(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent invalid table stats payload"),
            ));
        };
        Ok(stats)
    }

    pub(super) async fn shuffle_prepare_async(
        &mut self,
        req: &ShufflePrepareRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(128);
        write_shuffle_prepare_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode shuffle prepare"))?;
        self.write_all_timed(&buf, timeout, &label, "send shuffle prepare")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read shuffle prepare response",
                "closed connection during shuffle prepare",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn dag_stage_scatter_async(
        &mut self,
        req: &DagStageScatterRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.sql.len());
        write_dag_stage_scatter_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode DAG stage scatter"))?;
        self.write_all_timed(&buf, timeout, &label, "send DAG stage scatter")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read DAG stage scatter response",
                "closed connection during DAG stage scatter",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn shuffle_push_async(
        &mut self,
        exchange_id: u128,
        input_idx: u16,
        wire_bytes: &[u8],
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(32 + wire_bytes.len());
        write_shuffle_push_with_limit(
            &mut buf,
            exchange_id,
            input_idx,
            wire_bytes,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, label, "encode shuffle push block"))?;
        self.write_all_timed(&buf, timeout, label, "send shuffle push block")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                label,
                "read shuffle push ack",
                "closed connection during shuffle push",
            )
            .await?;
        let _ = self.unpack_status(&frame, label)?;
        Ok(())
    }

    pub(super) async fn shuffle_eof_async(
        &mut self,
        exchange_id: u128,
        input_idx: u16,
        sender_id: &str,
        timeout: Duration,
        label: &str,
    ) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(32 + sender_id.len());
        write_shuffle_eof_with_limit(
            &mut buf,
            exchange_id,
            input_idx,
            sender_id,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, label, "encode shuffle EOF"))?;
        self.write_all_timed(&buf, timeout, label, "send shuffle EOF")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                label,
                "read shuffle EOF ack",
                "closed connection during shuffle EOF",
            )
            .await?;
        let _ = self.unpack_status(&frame, label)?;
        Ok(())
    }

    pub(super) async fn begin_dag_stage_async(
        &mut self,
        req: &DagStageStreamRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.sql.len());
        write_dag_stage_stream_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode DAG stage stream"))?;
        self.write_all_timed(&buf, timeout, &label, "send DAG stage stream")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read DAG stage stream header",
                "closed connection during DAG stage stream header",
            )
            .await?;
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent empty DAG stage stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some(header) => Ok(header),
                None => {
                    self.last_transport_broken = true;
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent invalid DAG stage stream header"),
                    ))
                }
            },
            STATUS_ERROR => Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected DAG stage stream status {other}"),
                ))
            }
        }
    }

    pub(super) async fn shuffle_abort_async(
        &mut self,
        exchange_id: u128,
        reason: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32 + reason.len());
        write_shuffle_abort_with_limit(&mut buf, exchange_id, reason, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode shuffle abort"))?;
        self.write_all_timed(&buf, timeout, &label, "send shuffle abort")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read shuffle abort ack",
                "closed connection during shuffle abort",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn tx_begin_async(
        &mut self,
        gtx_id: u128,
        read_only: bool,
        current_db: &str,
        idle_timeout_ms: u64,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(64 + current_db.len());
        write_tx_begin_with_limit(
            &mut buf,
            gtx_id,
            read_only,
            current_db,
            idle_timeout_ms,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx begin"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx begin")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx begin ack",
                "closed connection during tx begin",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn tx_query_async(
        &mut self,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<QueryResult, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(64 + current_db.len() + sql.len());
        write_tx_query_with_limit(
            &mut buf,
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx query"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx query")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx query response",
                "closed connection during tx query",
            )
            .await?;
        let body = self.unpack_status(&frame, &label)?;
        let Some(decoded) = decode_result(body) else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent invalid tx query result"),
            ));
        };
        let columns: Vec<String> = decoded.columns.iter().map(|s| (*s).to_owned()).collect();
        let types = decoded.types.clone();
        let mut rows = Vec::with_capacity(decoded.row_count);
        let mut cursor = decoded.rows();
        let mut row = Vec::new();
        while cursor.next_into(&mut row) {
            rows.push(std::mem::take(&mut row));
        }
        Ok(QueryResult {
            columns,
            types,
            rows,
        })
    }

    pub(super) async fn begin_tx_query_stream_async(
        &mut self,
        gtx_id: u128,
        current_db: &str,
        sql: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(Vec<String>, Vec<DataType>), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(64 + current_db.len() + sql.len());
        write_tx_query_stream_with_limit(
            &mut buf,
            gtx_id,
            current_db,
            sql,
            settings,
            identity,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx query stream"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx query stream")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx query stream header",
                "closed connection during tx query stream",
            )
            .await?;
        let Some((&status, body)) = frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent empty tx query stream header"),
            ));
        };
        match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some(header) => Ok(header),
                None => {
                    self.last_transport_broken = true;
                    Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent invalid tx query stream header"),
                    ))
                }
            },
            STATUS_ERROR => Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected tx query stream status {other}"),
                ))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn begin_tx_insert_async(
        &mut self,
        gtx_id: u128,
        current_db: &str,
        prefix: &str,
        format: &str,
        settings: &[Setting],
        identity: Option<&coordinator::ExecutionIdentity>,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(96 + current_db.len() + prefix.len() + format.len());
        write_tx_insert_with_limit(
            &mut buf,
            gtx_id,
            current_db,
            prefix,
            format,
            settings,
            identity,
            self.max_message_size,
        )
        .map_err(|e| map_io_error(e, &label, "encode tx insert"))?;
        self.write_all_timed(&buf, timeout, &label, "begin tx insert")
            .await
    }

    pub(super) async fn tx_savepoint_async(
        &mut self,
        gtx_id: u128,
        op: TxSavepointOp,
        name: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32 + name.len());
        write_tx_savepoint_with_limit(&mut buf, gtx_id, op, name, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx savepoint"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx savepoint")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx savepoint ack",
                "closed connection during tx savepoint",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn tx_prepare_async(
        &mut self,
        gtx_id: u128,
        timeout_ms: u64,
        endpoint: &NodeEndpoint,
    ) -> Result<bool, Error> {
        let timeout = endpoint_timeout(endpoint).max(Duration::from_millis(timeout_ms + 2_000));
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32);
        write_tx_prepare_with_limit(&mut buf, gtx_id, timeout_ms, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx prepare"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx prepare")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx prepare response",
                "closed connection during tx prepare",
            )
            .await?;
        let res = decode_tx_prepare_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    pub(super) async fn tx_commit_async(
        &mut self,
        gtx_id: u128,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(24);
        write_tx_commit_with_limit(&mut buf, gtx_id, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx commit"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx commit")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx commit ack",
                "closed connection during tx commit",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn tx_abort_async(
        &mut self,
        gtx_id: u128,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(24);
        write_tx_abort_with_limit(&mut buf, gtx_id, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode tx abort"))?;
        self.write_all_timed(&buf, timeout, &label, "send tx abort")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read tx abort ack",
                "closed connection during tx abort",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }

    pub(super) async fn backup_shard_async(
        &mut self,
        req: &ShardBackupRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<ShardBackupResult, Error> {
        let write_timeout = endpoint_timeout(endpoint);
        // Backups may transfer large data volumes; allow long server-side execution while
        // still respecting peer disconnects and explicit KILL BACKUP cancellation.
        let read_timeout = write_timeout.max(Duration::from_secs(3_600));
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.canonical_sql.len());
        write_backup_shard_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode backup shard"))?;
        self.write_all_timed(&buf, write_timeout, &label, "send backup shard")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                read_timeout,
                &label,
                "read backup shard response",
                "closed connection during shard backup",
            )
            .await?;
        let res = decode_backup_shard_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    pub(super) async fn restore_shard_async(
        &mut self,
        req: &ShardRestoreRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<ShardRestoreResult, Error> {
        let write_timeout = endpoint_timeout(endpoint);
        let read_timeout = write_timeout.max(Duration::from_secs(3_600));
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256 + req.canonical_sql.len());
        write_restore_shard_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode restore shard"))?;
        self.write_all_timed(&buf, write_timeout, &label, "send restore shard")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                read_timeout,
                &label,
                "read restore shard response",
                "closed connection during shard restore",
            )
            .await?;
        let res = decode_restore_shard_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    pub(super) async fn kill_backup_async(
        &mut self,
        backup_id: &str,
        endpoint: &NodeEndpoint,
    ) -> Result<bool, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(8 + backup_id.len());
        write_kill_backup_with_limit(&mut buf, backup_id, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode kill backup"))?;
        self.write_all_timed(&buf, timeout, &label, "send kill backup")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read kill backup response",
                "closed connection during kill backup",
            )
            .await?;
        let res = decode_kill_backup_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    pub(super) async fn search_term_stats_async(
        &mut self,
        req: &SearchTermStatsRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<SearchTermStatsResponse, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(128);
        write_search_term_stats_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode search term stats"))?;
        self.write_all_timed(&buf, timeout, &label, "send search term stats")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read search term stats response",
                "closed connection during search term stats",
            )
            .await?;
        let res = decode_search_term_stats_response(&frame);
        self.guard_wire_decode(&frame, res)
    }

    pub(super) async fn search_scatter_async(
        &mut self,
        req: &SearchScatterRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<SearchScatterResponse, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(256);
        write_search_scatter_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode search scatter"))?;
        self.write_all_timed(&buf, timeout, &label, "send search scatter")
            .await?;

        let open_frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read search scatter open frame",
                "closed connection during search scatter",
            )
            .await?;
        let mut wire_bytes = 4u64.saturating_add(open_frame.len() as u64);
        let open_res = decode_search_scatter_open(&open_frame);
        let (snapshot_token, branch_count) = self.guard_wire_decode(&open_frame, open_res)?;

        let mut branches = Vec::with_capacity(usize::from(branch_count));
        for _ in 0..branch_count {
            let hdr_frame = match self
                .read_frame_timed(
                    self.max_message_size,
                    timeout,
                    &label,
                    "read search scatter branch header",
                    "closed connection during search scatter branch header",
                )
                .await
            {
                Ok(frame) => frame,
                Err(err) => {
                    // Opening frame already arrived from the peer, so this is not an idle stale socket.
                    self.last_stale_retryable = false;
                    return Err(err);
                }
            };
            wire_bytes = wire_bytes.saturating_add(4u64.saturating_add(hdr_frame.len() as u64));
            let Some((&status, body)) = hdr_frame.split_first() else {
                self.last_transport_broken = true;
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent empty search scatter branch header"),
                ));
            };
            let (branch_id, has_row_locator, columns, types) = match status {
                STATUS_STREAM_HEADER => match decode_search_scatter_branch_header(body) {
                    Some(parsed) => parsed,
                    None => {
                        self.last_transport_broken = true;
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!("node {label} sent invalid search scatter branch header"),
                        ));
                    }
                },
                STATUS_ERROR => {
                    self.last_transport_broken = true;
                    return Err(decode_status_error(body, &label));
                }
                other => {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "node {label} sent unexpected search scatter header status {other}"
                        ),
                    ));
                }
            };

            let schema = Arc::new(BlockSchema::new(types.clone()));
            let mut blocks = Vec::new();
            loop {
                let frame = match self
                    .read_frame_timed(
                        self.max_message_size,
                        timeout,
                        &label,
                        "read search scatter branch block",
                        "closed connection during search scatter branch stream",
                    )
                    .await
                {
                    Ok(frame) => frame,
                    Err(err) => {
                        self.last_stale_retryable = false;
                        return Err(err);
                    }
                };
                wire_bytes = wire_bytes.saturating_add(4u64.saturating_add(frame.len() as u64));
                let Some((&status, body)) = frame.split_first() else {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent empty search scatter stream frame"),
                    ));
                };
                match status {
                    STATUS_STREAM_BLOCK => {
                        let block = decode_stream_block(&schema, body, &MemoryTracker::unlimited())
                            .inspect_err(|_| {
                                self.last_transport_broken = true;
                            })?;
                        if block.rows() > 0 {
                            blocks.push(block);
                        }
                    }
                    STATUS_STREAM_END => break,
                    STATUS_ERROR => {
                        self.last_transport_broken = true;
                        return Err(decode_status_error(body, &label));
                    }
                    other => {
                        self.last_transport_broken = true;
                        return Err(Error::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "node {label} sent unexpected search scatter block status {other}"
                            ),
                        ));
                    }
                }
            }
            branches.push(SearchScatterBranchResult {
                branch_id,
                columns,
                types,
                has_row_locator,
                blocks,
            });
        }

        Ok(SearchScatterResponse {
            snapshot_token,
            branches,
            wire_bytes,
        })
    }

    pub(super) async fn fetch_by_locator_async(
        &mut self,
        req: &FetchByLocatorRequest,
        endpoint: &NodeEndpoint,
    ) -> Result<FetchByLocatorResponse, Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(32 + req.columns.len() * 4 + req.locators.len() * 16);
        write_fetch_by_locator_with_limit(&mut buf, req, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode fetch by locator"))?;
        self.write_all_timed(&buf, timeout, &label, "send fetch by locator")
            .await?;

        let hdr_frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read fetch by locator header",
                "closed connection during fetch by locator",
            )
            .await?;
        let mut wire_bytes = 4u64.saturating_add(hdr_frame.len() as u64);
        let Some((&status, body)) = hdr_frame.split_first() else {
            self.last_transport_broken = true;
            return Err(Error::new(
                ErrorCode::ProtocolError,
                format!("node {label} sent empty fetch by locator header"),
            ));
        };
        let types = match status {
            STATUS_STREAM_HEADER => match decode_stream_header(body) {
                Some((_, types)) => types,
                None => {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!("node {label} sent invalid fetch by locator header"),
                    ));
                }
            },
            // Clean single-frame error (e.g. SEARCH_SNAPSHOT_EXPIRED 5014): connection stays healthy.
            STATUS_ERROR => return Err(self.unpack_stream_error(body, &label)),
            other => {
                self.last_transport_broken = true;
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent unexpected fetch by locator status {other}"),
                ));
            }
        };

        let schema = Arc::new(BlockSchema::new(types));
        let mut blocks = Vec::new();
        loop {
            let frame = match self
                .read_frame_timed(
                    self.max_message_size,
                    timeout,
                    &label,
                    "read fetch by locator block",
                    "closed connection during fetch by locator stream",
                )
                .await
            {
                Ok(frame) => frame,
                Err(err) => {
                    // Header frame already arrived from the peer, so this is not an idle stale socket.
                    self.last_stale_retryable = false;
                    return Err(err);
                }
            };
            wire_bytes = wire_bytes.saturating_add(4u64.saturating_add(frame.len() as u64));
            let Some((&status, body)) = frame.split_first() else {
                self.last_transport_broken = true;
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!("node {label} sent empty fetch by locator stream frame"),
                ));
            };
            match status {
                STATUS_STREAM_BLOCK => {
                    let block = decode_stream_block(&schema, body, &MemoryTracker::unlimited())
                        .inspect_err(|_| {
                            self.last_transport_broken = true;
                        })?;
                    if block.rows() > 0 {
                        blocks.push(block);
                    }
                }
                STATUS_STREAM_END => break,
                STATUS_ERROR => {
                    self.last_transport_broken = true;
                    return Err(decode_status_error(body, &label));
                }
                other => {
                    self.last_transport_broken = true;
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "node {label} sent unexpected fetch by locator block status {other}"
                        ),
                    ));
                }
            }
        }

        Ok(FetchByLocatorResponse { blocks, wire_bytes })
    }

    pub(super) async fn release_search_snapshot_async(
        &mut self,
        snapshot_token: u64,
        endpoint: &NodeEndpoint,
    ) -> Result<(), Error> {
        let timeout = endpoint_timeout(endpoint);
        let label = format!("{} ({})", endpoint.id, endpoint.address);
        let mut buf = Vec::with_capacity(16);
        write_search_release_snapshot_with_limit(&mut buf, snapshot_token, self.max_message_size)
            .map_err(|e| map_io_error(e, &label, "encode search release snapshot"))?;
        self.write_all_timed(&buf, timeout, &label, "send search release snapshot")
            .await?;
        let frame = self
            .read_frame_timed(
                self.max_message_size,
                timeout,
                &label,
                "read search release snapshot ack",
                "closed connection during search release snapshot",
            )
            .await?;
        let _ = self.unpack_status(&frame, &label)?;
        Ok(())
    }
}

pub(super) fn endpoint_timeout(endpoint: &NodeEndpoint) -> Duration {
    Duration::from_millis(endpoint.timeout_ms)
}

async fn connect_tcp_async(
    address: &str,
    timeout: Duration,
    label: &str,
) -> Result<tokio::net::TcpStream, Error> {
    let deadline = tokio::time::Instant::now() + timeout;
    let remaining = || deadline.saturating_duration_since(tokio::time::Instant::now());
    let addrs: Vec<_> = tokio::time::timeout(remaining(), tokio::net::lookup_host(address))
        .await
        .map_err(|_| map_timeout_error(label, "resolve address"))?
        .map_err(|e| map_io_error(e, label, "resolve address"))?
        .collect();
    if addrs.is_empty() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("node {label} address did not resolve"),
        ));
    }
    let mut last_err: Option<Error> = None;
    for addr in addrs {
        let rem = remaining();
        if rem.is_zero() {
            return Err(map_timeout_error(label, "connect"));
        }
        match tokio::time::timeout(rem, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(err)) => last_err = Some(map_io_error(err, label, "connect")),
            Err(_) => return Err(map_timeout_error(label, "connect")),
        }
    }
    Err(last_err
        .unwrap_or_else(|| map_io_error(io::Error::other("connection failed"), label, "connect")))
}

fn connect_with_timeout(address: &str, timeout: Duration, label: &str) -> Result<TcpStream, Error> {
    let addrs: Vec<_> = address
        .to_socket_addrs()
        .map_err(|e| map_io_error(e, label, "resolve address"))?
        .collect();
    if addrs.is_empty() {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("node {label} address did not resolve"),
        ));
    }
    let mut last_err = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(map_io_error(
        last_err.unwrap_or_else(|| io::Error::other("connection failed")),
        label,
        "connect",
    ))
}

fn map_io_error(err: io::Error, label: &str, action: &str) -> Error {
    // Preserve wrapped protocol/frame errors (`RequestTooLarge`, `ProtocolError`, etc.)
    // instead of collapsing them into `IoError`.
    if err.get_ref().is_some_and(|inner| inner.is::<Error>()) {
        return Error::from(err).with_context(format!("node {label} failed to {action}"));
    }
    let code = match err.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => ErrorCode::TimeoutExceeded,
        _ => ErrorCode::IoError,
    };
    Error::new(code, format!("node {label} failed to {action}: {err}"))
}

fn map_timeout_error(label: &str, action: &str) -> Error {
    Error::new(
        ErrorCode::TimeoutExceeded,
        format!("node {label} timed out while trying to {action}"),
    )
}

fn unpack_status<'a>(frame: &'a [u8], label: &str) -> Result<&'a [u8], Error> {
    let Some((&status, body)) = frame.split_first() else {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("node {label} sent an empty response frame"),
        ));
    };
    match status {
        STATUS_OK => Ok(body),
        STATUS_ERROR => Err(decode_status_error(body, label)),
        other => Err(Error::new(
            ErrorCode::ProtocolError,
            format!("node {label} sent unknown response status {other}"),
        )),
    }
}

pub(super) fn decode_status_error(body: &[u8], label: &str) -> Error {
    if let Some((code_num, text)) = decode_error(body) {
        let code = ErrorCode::from_number(code_num).unwrap_or(ErrorCode::InternalError);
        let message = strip_exception_prefix(text).to_owned();
        Error::new(code, message)
    } else {
        Error::new(
            ErrorCode::ProtocolError,
            format!("node {label} sent a malformed error response"),
        )
    }
}

fn strip_exception_prefix(text: &str) -> &str {
    if let Some(rest) = text.strip_prefix("CoordinatorDB::Exception [")
        && let Some((_, message)) = rest.split_once("]: ")
    {
        return message;
    }
    text
}
