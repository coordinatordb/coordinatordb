/*!
 * Neutral RPC transport abstraction ([`MetastoreRpcTransport`]) and OpenRaft 0.10
 * [`RaftNetworkFactory`] / [`RaftNetworkV2`] adapter.
 *
 * Keeping the wire transport behind a trait lets `coordinator-metastore` stay free of
 * TCP/TLS dependencies while sharing the server's existing native TCP/TLS port in
 * production (`coordinator-cli`) and using an in-memory router in unit tests.
 */

use crate::types::{
    FullSnapshotRpc, MetaNode, MetaTypeConfig, MetastoreRpcRequest, MetastoreRpcResponse,
    RaftNodeId,
};
use coordinator_types::Error;
use openraft::AnyError;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/** Boxed async result returned by [`MetastoreRpcTransport::send_rpc`]. */
pub type RpcFuture<'a> =
    Pin<Box<dyn Future<Output = Result<MetastoreRpcResponse, Error>> + Send + 'a>>;

/**
 * Transport seam used by [`MetastoreService`](crate::MetastoreService) to deliver Raft and
 * forwarded client RPCs to peer nodes.
 */
pub trait MetastoreRpcTransport: Send + Sync + 'static {
    /**
     * Send one [`MetastoreRpcRequest`] to `target_node` and await its response within `timeout`.
     *
     * # Errors
     *
     * Returns `IO_ERROR`, `TIMEOUT_EXCEEDED`, `AUTHENTICATION_FAILED`, or `PROTOCOL_ERROR`
     * when the peer cannot be reached or rejects the request.
     */
    fn send_rpc<'a>(
        &'a self,
        target_raft_id: RaftNodeId,
        target_node: &'a MetaNode,
        request: MetastoreRpcRequest,
        timeout: Duration,
    ) -> RpcFuture<'a>;

    /**
     * Return whether every known remote peer in `peer_addresses` has negotiated
     * [`WireCapabilities::CLUSTER_VERSION_GATE`], making it safe to replicate
     * `UpdateNodeVersion` / `FinalizeClusterUpgrade` Raft entries without breaking
     * legacy v23 (`0.1.49`) followers.
     *
     * In-memory test transports default to `true`.
     */
    fn peers_support_version_gate(&self, _peer_addresses: &[String]) -> bool {
        true
    }
}

/** OpenRaft network factory wrapping a shared [`MetastoreRpcTransport`]. */
pub(crate) struct OpenRaftNetworkFactory {
    transport: Arc<dyn MetastoreRpcTransport>,
}

impl OpenRaftNetworkFactory {
    pub(crate) fn new(transport: Arc<dyn MetastoreRpcTransport>) -> Self {
        Self { transport }
    }
}

impl RaftNetworkFactory<MetaTypeConfig> for OpenRaftNetworkFactory {
    type Network = OpenRaftNetworkClient;

    async fn new_client(&mut self, target: RaftNodeId, node: &MetaNode) -> Self::Network {
        OpenRaftNetworkClient {
            target,
            node: node.clone(),
            transport: Arc::clone(&self.transport),
        }
    }
}

/** Per-peer OpenRaft 0.10 client implementing [`RaftNetworkV2`]. */
pub(crate) struct OpenRaftNetworkClient {
    target: RaftNodeId,
    node: MetaNode,
    transport: Arc<dyn MetastoreRpcTransport>,
}

fn unreachable_rpc(err: impl ToString) -> RPCError<MetaTypeConfig> {
    RPCError::Unreachable(Unreachable::new(&AnyError::error(err.to_string())))
}

impl RaftNetworkV2<MetaTypeConfig> for OpenRaftNetworkClient {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<MetaTypeConfig>, RPCError<MetaTypeConfig>> {
        let timeout = option.hard_ttl();
        let reply = self
            .transport
            .send_rpc(
                self.target,
                &self.node,
                MetastoreRpcRequest::AppendEntries(rpc),
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        match reply {
            MetastoreRpcResponse::AppendEntries(stream_res) => Ok(stream_res.map_err(Into::into)),
            MetastoreRpcResponse::Error { message, .. } => Err(unreachable_rpc(message)),
            other => Err(unreachable_rpc(format!(
                "unexpected response to AppendEntries: {other:?}"
            ))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<MetaTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaTypeConfig>, RPCError<MetaTypeConfig>> {
        let timeout = option.hard_ttl();
        let reply = self
            .transport
            .send_rpc(
                self.target,
                &self.node,
                MetastoreRpcRequest::Vote(rpc),
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        match reply {
            MetastoreRpcResponse::Vote(resp) => Ok(resp),
            MetastoreRpcResponse::Error { message, .. } => Err(unreachable_rpc(message)),
            other => Err(unreachable_rpc(format!(
                "unexpected response to Vote: {other:?}"
            ))),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<MetaTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<MetaTypeConfig>, RPCError<MetaTypeConfig>> {
        let timeout = option.hard_ttl();
        let reply = self
            .transport
            .send_rpc(
                self.target,
                &self.node,
                MetastoreRpcRequest::PreVote(rpc),
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        match reply {
            MetastoreRpcResponse::Vote(resp) => Ok(resp),
            MetastoreRpcResponse::Error { message, .. } => Err(unreachable_rpc(message)),
            other => Err(unreachable_rpc(format!(
                "unexpected response to PreVote: {other:?}"
            ))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<MetaTypeConfig>,
        snapshot: SnapshotOf<MetaTypeConfig, Vec<u8>>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<MetaTypeConfig>, StreamingError<MetaTypeConfig>> {
        let timeout = option.hard_ttl().max(Duration::from_secs(15));
        let rpc = MetastoreRpcRequest::InstallSnapshot(FullSnapshotRpc {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot,
        });
        let send_fut = self
            .transport
            .send_rpc(self.target, &self.node, rpc, timeout);
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            res = send_fut => {
                let reply = res.map_err(|e| StreamingError::Unreachable(Unreachable::new(&AnyError::error(e.to_string()))))?;
                match reply {
                    MetastoreRpcResponse::InstallSnapshot { vote } => Ok(SnapshotResponse { vote }),
                    MetastoreRpcResponse::Error { message, .. } => Err(StreamingError::Unreachable(
                        Unreachable::new(&AnyError::error(message)),
                    )),
                    other => Err(StreamingError::Unreachable(Unreachable::new(&AnyError::error(
                        format!("unexpected response to InstallSnapshot: {other:?}"),
                    )))),
                }
            }
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<MetaTypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<MetaTypeConfig>, RPCError<MetaTypeConfig>> {
        let timeout = option.hard_ttl();
        let reply = self
            .transport
            .send_rpc(
                self.target,
                &self.node,
                MetastoreRpcRequest::TransferLeader(req),
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        match reply {
            MetastoreRpcResponse::TransferLeader(resp) => Ok(resp),
            MetastoreRpcResponse::Error { message, .. } => Err(unreachable_rpc(message)),
            other => Err(unreachable_rpc(format!(
                "unexpected response to TransferLeader: {other:?}"
            ))),
        }
    }
}
