/*!
 * Wire codecs for distributed table statistics, MPP shuffle exchange control and
 * peer-to-peer block pushes, and multi-stage DAG scatter/stream RPCs.
 */

use super::session::{
    append_execution_identity, append_query_params, append_settings,
    decode_optional_execution_identity, decode_query_params, decode_query_settings,
};
use super::wire::{
    push_long_str, push_short_str, take_be_u16, take_be_u32, take_be_u64, take_be_u128, take_byte,
    take_long_str, take_str_ref, take_u8, write_parts,
};
use super::{
    REQUEST_DAG_STAGE_SCATTER, REQUEST_DAG_STAGE_STREAM, REQUEST_SHUFFLE_ABORT,
    REQUEST_SHUFFLE_EOF, REQUEST_SHUFFLE_PREPARE, REQUEST_SHUFFLE_PUSH, REQUEST_TABLE_STATS,
    Request, STATUS_OK,
};
use coordinator::{DataType, Error, ErrorCode, TableStatsSnapshot};
use coordinator_cluster::{
    ClusterStats, DagGroupByMode, DagJoinMode, DagPlanConfig, DagStageOutputTarget,
    DagStageScatterRequest, DagStageStreamRequest, PlannerSettings, ShuffleInputSpec, ShuffleMode,
    ShufflePrepareRequest,
};
use coordinator_columns::{NullKeyPolicy, WireCompression};
use std::io::{self, Write};

/** Send a [`REQUEST_TABLE_STATS`] frame querying local row/byte totals of `db.table`. */
pub fn write_table_stats_with_limit(
    writer: &mut impl Write,
    db: &str,
    table: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(db.len() + table.len() + 8);
    payload.push(REQUEST_TABLE_STATS);
    push_short_str(&mut payload, db);
    push_short_str(&mut payload, table);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Build the `STATUS_OK` response for [`REQUEST_TABLE_STATS`]. */
pub fn table_stats_response(stats: Option<TableStatsSnapshot>) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.push(STATUS_OK);
    match stats {
        Some(s) => {
            payload.push(1);
            payload.extend_from_slice(&s.rows.to_be_bytes());
            payload.extend_from_slice(&s.bytes.to_be_bytes());
        }
        None => payload.push(0),
    }
    payload
}

/** Decode the body after `STATUS_OK` of a [`REQUEST_TABLE_STATS`] response. */
pub fn decode_table_stats(mut body: &[u8]) -> Option<Option<TableStatsSnapshot>> {
    let present = take_byte(&mut body)?;
    match present {
        0 if body.is_empty() => Some(None),
        1 => {
            let rows = take_be_u64(&mut body)?;
            let bytes = take_be_u64(&mut body)?;
            body.is_empty()
                .then_some(Some(TableStatsSnapshot { rows, bytes }))
        }
        _ => None,
    }
}

/** Send a [`REQUEST_SHUFFLE_PREPARE`] frame registering shuffle inboxes on a worker. */
pub fn write_shuffle_prepare_with_limit(
    writer: &mut impl Write,
    req: &ShufflePrepareRequest,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(128);
    payload.push(REQUEST_SHUFFLE_PREPARE);
    payload.extend_from_slice(&req.exchange_id.to_be_bytes());
    payload.extend_from_slice(&req.buffer_bytes.to_be_bytes());
    payload.extend_from_slice(&req.timeout_ms.to_be_bytes());
    payload.extend_from_slice(&(req.inputs.len() as u16).to_be_bytes());
    for input in &req.inputs {
        payload.extend_from_slice(&input.input_idx.to_be_bytes());
        payload.extend_from_slice(&(input.expected_senders as u32).to_be_bytes());
        payload.extend_from_slice(&(input.types.len() as u32).to_be_bytes());
        for ty in &input.types {
            push_short_str(&mut payload, &ty.to_string());
        }
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

fn append_cluster_stats(payload: &mut Vec<u8>, stats: &ClusterStats) {
    payload.extend_from_slice(&(stats.len() as u32).to_be_bytes());
    for ((db, table), st) in stats {
        push_short_str(payload, db);
        push_short_str(payload, table);
        payload.extend_from_slice(&st.rows.to_be_bytes());
        payload.extend_from_slice(&st.bytes.to_be_bytes());
    }
}

fn decode_cluster_stats(r: &mut &[u8]) -> Result<ClusterStats, Error> {
    let invalid = |msg: &'static str| Error::new(ErrorCode::ProtocolError, msg);
    let count = take_be_u32(r).ok_or_else(|| invalid("invalid DAG cluster stats"))? as usize;
    let mut stats = ClusterStats::new();
    for _ in 0..count {
        let db = take_str_ref(r)
            .ok_or_else(|| invalid("invalid DAG cluster stats"))?
            .to_owned();
        let table = take_str_ref(r)
            .ok_or_else(|| invalid("invalid DAG cluster stats"))?
            .to_owned();
        let rows = take_be_u64(r).ok_or_else(|| invalid("invalid DAG cluster stats"))?;
        let bytes = take_be_u64(r).ok_or_else(|| invalid("invalid DAG cluster stats"))?;
        stats.insert((db, table), TableStatsSnapshot { rows, bytes });
    }
    Ok(stats)
}

pub(super) fn append_dag_config(payload: &mut Vec<u8>, cfg: &DagPlanConfig) {
    payload.extend_from_slice(&(cfg.shard_count as u32).to_be_bytes());
    payload.extend_from_slice(&cfg.broadcast_threshold_bytes.to_be_bytes());
    payload.push(match cfg.join_mode {
        DagJoinMode::Auto => 0,
        DagJoinMode::Shuffle => 1,
        DagJoinMode::Broadcast => 2,
    });
    payload.push(match cfg.group_by_mode {
        DagGroupByMode::Auto => 0,
        DagGroupByMode::Shuffle => 1,
    });
    let mut opt_flags = 0u8;
    if cfg.optimizer.enable_cbo {
        opt_flags |= 1 << 0;
    }
    if cfg.optimizer.enable_join_reordering {
        opt_flags |= 1 << 1;
    }
    if cfg.optimizer.enable_runtime_bloom_filters {
        opt_flags |= 1 << 2;
    }
    if cfg.optimizer.read_merged_final {
        opt_flags |= 1 << 3;
    }
    payload.push(opt_flags);
    payload.extend_from_slice(&cfg.optimizer.runtime_filter_max_bytes.to_be_bytes());
}

pub(super) fn decode_dag_config(r: &mut &[u8]) -> Result<DagPlanConfig, Error> {
    let invalid = |msg: &'static str| Error::new(ErrorCode::ProtocolError, msg);
    let shard_count = take_be_u32(r).ok_or_else(|| invalid("invalid DAG config"))? as usize;
    let broadcast_threshold_bytes = take_be_u64(r).ok_or_else(|| invalid("invalid DAG config"))?;
    let join_mode = match take_byte(r).ok_or_else(|| invalid("invalid DAG config"))? {
        0 => DagJoinMode::Auto,
        1 => DagJoinMode::Shuffle,
        2 => DagJoinMode::Broadcast,
        _ => return Err(invalid("invalid DAG join mode")),
    };
    let group_by_mode = match take_byte(r).ok_or_else(|| invalid("invalid DAG config"))? {
        0 => DagGroupByMode::Auto,
        1 => DagGroupByMode::Shuffle,
        _ => return Err(invalid("invalid DAG group_by mode")),
    };
    let opt_flags = take_byte(r).ok_or_else(|| invalid("invalid DAG optimizer flags"))?;
    let runtime_filter_max_bytes =
        take_be_u64(r).ok_or_else(|| invalid("invalid DAG runtime_filter_max_bytes"))?;
    Ok(DagPlanConfig {
        shard_count,
        broadcast_threshold_bytes,
        join_mode,
        group_by_mode,
        optimizer: PlannerSettings {
            enable_cbo: (opt_flags & (1 << 0)) != 0,
            enable_join_reordering: (opt_flags & (1 << 1)) != 0,
            enable_runtime_bloom_filters: (opt_flags & (1 << 2)) != 0,
            runtime_filter_max_bytes,
            read_merged_final: (opt_flags & (1 << 3)) != 0,
        },
    })
}

/** Send a [`REQUEST_DAG_STAGE_SCATTER`] frame launching an intermediate DAG stage on a worker. */
pub fn write_dag_stage_scatter_with_limit(
    writer: &mut impl Write,
    req: &DagStageScatterRequest,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(req.sql.len() + 256);
    payload.push(REQUEST_DAG_STAGE_SCATTER);
    payload.extend_from_slice(&req.exchange_id.to_be_bytes());
    payload.extend_from_slice(&req.stage_id.to_be_bytes());
    payload.extend_from_slice(&req.catalog_version.to_be_bytes());
    payload.extend_from_slice(&req.plan_fingerprint.to_be_bytes());
    push_short_str(&mut payload, &req.sender_id);
    push_short_str(&mut payload, &req.current_db);
    push_long_str(&mut payload, &req.sql);
    append_query_params(&mut payload, &req.params)?;
    append_cluster_stats(&mut payload, &req.cluster_stats);
    append_dag_config(&mut payload, &req.dag_config);
    payload.push(match req.compression {
        WireCompression::None => 0u8,
        WireCompression::Lz4 => 1u8,
        WireCompression::Zstd => 2u8,
    });
    payload.extend_from_slice(&(req.consumed_inputs.len() as u16).to_be_bytes());
    for &idx in &req.consumed_inputs {
        payload.extend_from_slice(&idx.to_be_bytes());
    }
    payload.extend_from_slice(&(req.outputs.len() as u16).to_be_bytes());
    for out in &req.outputs {
        payload.extend_from_slice(&out.input_idx.to_be_bytes());
        match &out.mode {
            ShuffleMode::Broadcast => payload.push(0),
            ShuffleMode::HashPartition {
                key_columns,
                key_collations,
                null_policy,
            } => {
                payload.push(1);
                payload.extend_from_slice(&(key_columns.len() as u32).to_be_bytes());
                for &c in key_columns {
                    payload.extend_from_slice(&(c as u32).to_be_bytes());
                }
                payload.extend_from_slice(&(key_collations.len() as u32).to_be_bytes());
                for &coll in key_collations {
                    let name = coordinator_types::collation_name(coll).unwrap_or_default();
                    push_short_str(&mut payload, &name);
                }
                match *null_policy {
                    NullKeyPolicy::HashNull => payload.push(0),
                    NullKeyPolicy::DropNull => payload.push(1),
                    NullKeyPolicy::KeepLocal(bucket) => {
                        payload.push(2);
                        payload.extend_from_slice(&(bucket as u32).to_be_bytes());
                    }
                }
            }
        }
        payload.extend_from_slice(&(out.target_shard_ids.len() as u32).to_be_bytes());
        for id in &out.target_shard_ids {
            push_short_str(&mut payload, id);
        }
        match out.emit_columns {
            Some(n) => {
                payload.push(1);
                payload.extend_from_slice(&(n as u32).to_be_bytes());
            }
            None => payload.push(0),
        }
    }
    append_settings(&mut payload, &req.settings)?;
    match req.gtx_id {
        Some(gtx_id) => {
            payload.push(1);
            payload.extend_from_slice(&gtx_id.to_be_bytes());
        }
        None => payload.push(0),
    }
    append_execution_identity(&mut payload, req.identity.as_ref());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_SHUFFLE_PUSH`] frame carrying one compressed columnar wire block. */
pub fn write_shuffle_push_with_limit(
    writer: &mut impl Write,
    exchange_id: u128,
    input_idx: u16,
    wire_bytes: &[u8],
    max_message: usize,
) -> io::Result<()> {
    let mut header = [0u8; 19];
    header[0] = REQUEST_SHUFFLE_PUSH;
    header[1..17].copy_from_slice(&exchange_id.to_be_bytes());
    header[17..19].copy_from_slice(&input_idx.to_be_bytes());
    write_parts(
        writer,
        &[&header, wire_bytes],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_SHUFFLE_EOF`] frame signaling end-of-stream from `sender_id`. */
pub fn write_shuffle_eof_with_limit(
    writer: &mut impl Write,
    exchange_id: u128,
    input_idx: u16,
    sender_id: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(21 + sender_id.len());
    payload.push(REQUEST_SHUFFLE_EOF);
    payload.extend_from_slice(&exchange_id.to_be_bytes());
    payload.extend_from_slice(&input_idx.to_be_bytes());
    push_short_str(&mut payload, sender_id);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_DAG_STAGE_STREAM`] frame running a final DAG stage and streaming blocks. */
pub fn write_dag_stage_stream_with_limit(
    writer: &mut impl Write,
    req: &DagStageStreamRequest,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(req.sql.len() + 256);
    payload.push(REQUEST_DAG_STAGE_STREAM);
    payload.extend_from_slice(&req.exchange_id.to_be_bytes());
    payload.extend_from_slice(&req.stage_id.to_be_bytes());
    payload.extend_from_slice(&req.catalog_version.to_be_bytes());
    payload.extend_from_slice(&req.plan_fingerprint.to_be_bytes());
    push_short_str(&mut payload, &req.current_db);
    push_long_str(&mut payload, &req.sql);
    append_query_params(&mut payload, &req.params)?;
    append_cluster_stats(&mut payload, &req.cluster_stats);
    append_dag_config(&mut payload, &req.dag_config);
    payload.extend_from_slice(&(req.consumed_inputs.len() as u16).to_be_bytes());
    for &idx in &req.consumed_inputs {
        payload.extend_from_slice(&idx.to_be_bytes());
    }
    append_settings(&mut payload, &req.settings)?;
    match req.gtx_id {
        Some(gtx_id) => {
            payload.push(1);
            payload.extend_from_slice(&gtx_id.to_be_bytes());
        }
        None => payload.push(0),
    }
    append_execution_identity(&mut payload, req.identity.as_ref());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_SHUFFLE_ABORT`] frame tearing down `exchange_id` on a worker. */
pub fn write_shuffle_abort_with_limit(
    writer: &mut impl Write,
    exchange_id: u128,
    reason: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(19 + reason.len());
    payload.push(REQUEST_SHUFFLE_ABORT);
    payload.extend_from_slice(&exchange_id.to_be_bytes());
    push_short_str(&mut payload, reason);
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

pub(super) fn decode_table_stats_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let db = take_str_ref(&mut r).ok_or_else(|| invalid("invalid table stats request"))?;
    let table = take_str_ref(&mut r).ok_or_else(|| invalid("invalid table stats request"))?;
    if !r.is_empty() {
        return Err(invalid("invalid table stats request"));
    }
    Ok(Request::TableStats { db, table })
}

pub(super) fn decode_shuffle_prepare(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
    let buffer_bytes = take_be_u64(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
    let timeout_ms = take_be_u64(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
    let count = take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))? as usize;
    let mut inputs = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let input_idx = take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
        let expected_senders =
            take_be_u32(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))? as usize;
        let type_count =
            take_be_u32(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))? as usize;
        let mut types = Vec::with_capacity(type_count.min(256));
        for _ in 0..type_count {
            let ty_name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid shuffle prepare"))?;
            let ty = DataType::from_name(ty_name)
                .map_err(|_| invalid("invalid shuffle prepare column type"))?;
            types.push(ty);
        }
        inputs.push(ShuffleInputSpec {
            input_idx,
            expected_senders,
            types,
        });
    }
    if !r.is_empty() {
        return Err(invalid("invalid shuffle prepare"));
    }
    Ok(Request::ShufflePrepare(ShufflePrepareRequest {
        exchange_id,
        inputs,
        buffer_bytes,
        timeout_ms,
    }))
}

pub(super) fn decode_dag_stage_scatter(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
    let stage_id = take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
    let catalog_version =
        take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
    let plan_fingerprint =
        take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
    let sender_id = take_str_ref(&mut r)
        .ok_or_else(|| invalid("invalid DAG stage scatter"))?
        .to_owned();
    let current_db = take_str_ref(&mut r)
        .ok_or_else(|| invalid("invalid DAG stage scatter"))?
        .to_owned();
    let sql = take_long_str(&mut r)
        .ok_or_else(|| invalid("invalid DAG stage scatter"))?
        .to_owned();
    let params = decode_query_params(&mut r)?;
    let cluster_stats = decode_cluster_stats(&mut r)?;
    let dag_config = decode_dag_config(&mut r)?;
    let compression = match take_byte(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? {
        0 => WireCompression::None,
        1 => WireCompression::Lz4,
        2 => WireCompression::Zstd,
        _ => return Err(invalid("invalid shuffle compression")),
    };
    let consumed_count =
        take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? as usize;
    let mut consumed_inputs = Vec::with_capacity(consumed_count.min(64));
    for _ in 0..consumed_count {
        consumed_inputs
            .push(take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?);
    }
    let out_count =
        take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? as usize;
    let mut outputs = Vec::with_capacity(out_count.min(32));
    for _ in 0..out_count {
        let input_idx = take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
        let mode = match take_byte(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? {
            0 => ShuffleMode::Broadcast,
            1 => {
                let k_count = take_be_u32(&mut r)
                    .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                    as usize;
                let mut key_columns = Vec::with_capacity(k_count.min(64));
                for _ in 0..k_count {
                    key_columns.push(
                        take_be_u32(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?
                            as usize,
                    );
                }
                let c_count = take_be_u32(&mut r)
                    .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                    as usize;
                let mut key_collations = Vec::with_capacity(c_count.min(64));
                for _ in 0..c_count {
                    let cname =
                        take_str_ref(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))?;
                    if cname.is_empty() {
                        key_collations.push(coordinator_types::Collation::Binary);
                    } else {
                        key_collations.push(coordinator_collation::intern(cname)?);
                    }
                }
                let null_policy =
                    match take_byte(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? {
                        0 => NullKeyPolicy::HashNull,
                        1 => NullKeyPolicy::DropNull,
                        2 => {
                            let bucket = take_be_u32(&mut r)
                                .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                                as usize;
                            NullKeyPolicy::KeepLocal(bucket)
                        }
                        _ => return Err(invalid("invalid shuffle null policy")),
                    };
                ShuffleMode::HashPartition {
                    key_columns,
                    key_collations,
                    null_policy,
                }
            }
            _ => return Err(invalid("invalid shuffle mode")),
        };
        let t_count =
            take_be_u32(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? as usize;
        let mut target_shard_ids = Vec::with_capacity(t_count.min(256));
        for _ in 0..t_count {
            target_shard_ids.push(
                take_str_ref(&mut r)
                    .ok_or_else(|| invalid("invalid DAG stage scatter"))?
                    .to_owned(),
            );
        }
        let emit_columns = match take_byte(&mut r)
            .ok_or_else(|| invalid("invalid DAG stage scatter"))?
        {
            0 => None,
            1 => Some(
                take_be_u32(&mut r).ok_or_else(|| invalid("invalid DAG stage scatter"))? as usize,
            ),
            _ => return Err(invalid("invalid shuffle emit_columns flag")),
        };
        outputs.push(DagStageOutputTarget {
            input_idx,
            mode,
            target_shard_ids,
            emit_columns,
        });
    }
    let (settings, mut tail) = decode_query_settings(r)?;
    let gtx_id = match take_u8(&mut tail) {
        Some(0) => None,
        Some(1) => {
            Some(take_be_u128(&mut tail).ok_or_else(|| invalid("invalid DAG stage scatter"))?)
        }
        _ => return Err(invalid("invalid DAG stage scatter")),
    };
    let identity = decode_optional_execution_identity(&mut tail)?;
    if !tail.is_empty() {
        return Err(invalid("invalid DAG stage scatter"));
    }
    Ok(Request::DagStageScatter(DagStageScatterRequest {
        exchange_id,
        stage_id,
        catalog_version,
        plan_fingerprint,
        sender_id,
        current_db,
        sql,
        params,
        cluster_stats,
        dag_config,
        outputs,
        consumed_inputs,
        compression,
        settings,
        gtx_id,
        identity,
    }))
}

pub(super) fn decode_shuffle_push(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle push"))?;
    let input_idx = take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle push"))?;
    Ok(Request::ShufflePush {
        exchange_id,
        input_idx,
        wire_bytes: r,
    })
}

pub(super) fn decode_shuffle_eof(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle eof"))?;
    let input_idx = take_be_u16(&mut r).ok_or_else(|| invalid("invalid shuffle eof"))?;
    let sender_id = take_str_ref(&mut r).ok_or_else(|| invalid("invalid shuffle eof"))?;
    if !r.is_empty() {
        return Err(invalid("invalid shuffle eof"));
    }
    Ok(Request::ShuffleEof {
        exchange_id,
        input_idx,
        sender_id,
    })
}

pub(super) fn decode_dag_stage_stream(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
    let stage_id = take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
    let catalog_version = take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
    let plan_fingerprint =
        take_be_u64(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?;
    let current_db = take_str_ref(&mut r)
        .ok_or_else(|| invalid("invalid DAG stage stream"))?
        .to_owned();
    let sql = take_long_str(&mut r)
        .ok_or_else(|| invalid("invalid DAG stage stream"))?
        .to_owned();
    let params = decode_query_params(&mut r)?;
    let cluster_stats = decode_cluster_stats(&mut r)?;
    let dag_config = decode_dag_config(&mut r)?;
    let consumed_count =
        take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))? as usize;
    let mut consumed_inputs = Vec::with_capacity(consumed_count.min(64));
    for _ in 0..consumed_count {
        consumed_inputs
            .push(take_be_u16(&mut r).ok_or_else(|| invalid("invalid DAG stage stream"))?);
    }
    let (settings, mut tail) = decode_query_settings(r)?;
    let gtx_id = match take_u8(&mut tail) {
        Some(0) => None,
        Some(1) => {
            Some(take_be_u128(&mut tail).ok_or_else(|| invalid("invalid DAG stage stream"))?)
        }
        _ => return Err(invalid("invalid DAG stage stream")),
    };
    let identity = decode_optional_execution_identity(&mut tail)?;
    if !tail.is_empty() {
        return Err(invalid("invalid DAG stage stream"));
    }
    Ok(Request::DagStageStream(DagStageStreamRequest {
        exchange_id,
        stage_id,
        catalog_version,
        plan_fingerprint,
        current_db,
        sql,
        params,
        cluster_stats,
        dag_config,
        consumed_inputs,
        settings,
        gtx_id,
        identity,
    }))
}

pub(super) fn decode_shuffle_abort(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let exchange_id = take_be_u128(&mut r).ok_or_else(|| invalid("invalid shuffle abort"))?;
    let reason = take_str_ref(&mut r).ok_or_else(|| invalid("invalid shuffle abort"))?;
    if !r.is_empty() {
        return Err(invalid("invalid shuffle abort"));
    }
    Ok(Request::ShuffleAbort {
        exchange_id,
        reason,
    })
}
