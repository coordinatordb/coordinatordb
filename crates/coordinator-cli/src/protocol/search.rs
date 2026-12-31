/*!
 * Wire codecs for distributed hybrid search: BM25 corpus term stats, Phase-1
 * candidate scatter, Phase-2 batch fetch by [`RowLocator`], and snapshot release.
 */

use super::results::decode_stream_header;
use super::session::{
    append_execution_identity, append_settings, decode_optional_execution_identity,
    decode_query_settings,
};
use super::wire::{
    decode_wire_error, frame_too_large, result_too_large, take_be_u16, take_be_u32, take_be_u64,
    take_u8, wire_compression_code, wire_compression_from_code, write_parts, write_varint,
};
use super::{
    MAX_SEARCH_PROBE_QUERY_BYTES, REQUEST_FETCH_BY_LOCATOR, REQUEST_SEARCH_RELEASE_SNAPSHOT,
    REQUEST_SEARCH_SCATTER, REQUEST_SEARCH_TERM_STATS, Request, STATUS_ERROR, STATUS_OK,
    STATUS_STREAM_HEADER,
};
use coordinator::{DataType, Error, ErrorCode, RowLocator};
use coordinator_cluster::{
    Bm25GlobalStatsEntry, FetchByLocatorRequest, MAX_SEARCH_BRANCHES, MAX_TERM_STATS_TERMS,
    MAX_TWO_PHASE_FETCH_COLUMNS, MAX_TWO_PHASE_FETCH_ROWS, SearchScatterBranch,
    SearchScatterRequest, SearchTermStatsRequest, SearchTermStatsResponse,
    bm25_global_stats_from_entries, bm25_global_stats_to_entries,
};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use std::sync::Arc;

/** Wire JSON header carried inside [`REQUEST_SEARCH_SCATTER`] before the typed settings tail. */
#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireSearchScatterHeader {
    database: String,
    table: String,
    user: String,
    catalog_version: u64,
    branches: Vec<SearchScatterBranch>,
    #[serde(default)]
    bm25_global_stats: Option<Vec<Bm25GlobalStatsEntry>>,
    pin_snapshot: bool,
    snapshot_ttl_ms: u64,
    compression: u8,
}

/**
 * Validate [`SearchTermStatsRequest`] safety bounds against OOM DoS before allocating or
 * transmitting a frame.
 *
 * # Errors
 *
 * Returns [`ErrorCode::InvalidArgument`] when `probes.len() > MAX_SEARCH_BRANCHES` or any
 * query exceeds [`MAX_SEARCH_PROBE_QUERY_BYTES`].
 */
fn validate_search_term_stats_request(req: &SearchTermStatsRequest) -> Result<(), Error> {
    if req.probes.len() > MAX_SEARCH_BRANCHES {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "search term stats probe count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                req.probes.len()
            ),
        ));
    }
    for probe in &req.probes {
        if probe.query.len() > MAX_SEARCH_PROBE_QUERY_BYTES {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "search term stats query length {} exceeds maximum {MAX_SEARCH_PROBE_QUERY_BYTES} bytes",
                    probe.query.len()
                ),
            ));
        }
    }
    Ok(())
}

/**
 * Send a [`REQUEST_SEARCH_TERM_STATS`] frame requesting shard-local BM25 corpus statistics.
 *
 * # Errors
 *
 * Returns [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::InvalidArgument`] when safety
 * bounds are exceeded or [`ErrorCode::RequestTooLarge`] when the frame exceeds `max_message`.
 */
pub fn write_search_term_stats_with_limit(
    writer: &mut impl Write,
    req: &SearchTermStatsRequest,
    max_message: usize,
) -> io::Result<()> {
    validate_search_term_stats_request(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    let json = serde_json::to_vec(req)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let kind = [REQUEST_SEARCH_TERM_STATS];
    write_parts(
        writer,
        &[&kind, &json],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/**
 * Encode a successful [`REQUEST_SEARCH_TERM_STATS`] JSON response payload (`[STATUS_OK][json]`).
 *
 * # Errors
 *
 * Returns [`ErrorCode::ResponseTooLarge`] when the payload exceeds `max_message`, or
 * [`ErrorCode::InternalError`] when JSON serialization or response bounds fail.
 */
pub fn search_term_stats_response(
    resp: &SearchTermStatsResponse,
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if resp.stats.len() > MAX_SEARCH_BRANCHES {
        return Err(Error::internal(format!(
            "search term stats response count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
            resp.stats.len()
        )));
    }
    let json = serde_json::to_vec(resp).map_err(|err| {
        Error::internal(format!("failed encoding search term stats response: {err}"))
    })?;
    if 1 + json.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    let mut payload = Vec::with_capacity(1 + json.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&json);
    Ok(payload)
}

/**
 * Decode a [`REQUEST_SEARCH_TERM_STATS`] response payload (`Ok(response)` or server error).
 *
 * Enforces [`MAX_SEARCH_BRANCHES`] and [`MAX_TERM_STATS_TERMS`] against malformed peer frames.
 *
 * # Errors
 *
 * Returns the server's error on [`STATUS_ERROR`], or [`ErrorCode::ProtocolError`] when the
 * response payload is truncated, malformed, or exceeds protocol bounds.
 */
pub fn decode_search_term_stats_response(payload: &[u8]) -> Result<SearchTermStatsResponse, Error> {
    match payload.first().copied() {
        Some(STATUS_OK) => {
            let resp: SearchTermStatsResponse =
                serde_json::from_slice(&payload[1..]).map_err(|err| {
                    Error::new(
                        ErrorCode::ProtocolError,
                        format!("invalid search term stats response payload: {err}"),
                    )
                })?;
            if resp.stats.len() > MAX_SEARCH_BRANCHES {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "search term stats response count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                        resp.stats.len()
                    ),
                ));
            }
            for dto in resp.stats.iter().flatten() {
                if dto.term_doc_freqs.len() > MAX_TERM_STATS_TERMS {
                    return Err(Error::new(
                        ErrorCode::ProtocolError,
                        format!(
                            "search term stats term count {} exceeds maximum {MAX_TERM_STATS_TERMS}",
                            dto.term_doc_freqs.len()
                        ),
                    ));
                }
            }
            Ok(resp)
        }
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "search term stats")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid search term stats response",
        )),
    }
}

/**
 * Send a [`REQUEST_SEARCH_SCATTER`] frame (`[kind=53][u32 header_len][json(header)][settings]`).
 *
 * # Errors
 *
 * Returns [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::InvalidArgument`] when branch
 * or global BM25 term bounds are exceeded, or [`ErrorCode::RequestTooLarge`] when the frame
 * exceeds `max_message`.
 */
pub fn write_search_scatter_with_limit(
    writer: &mut impl Write,
    req: &SearchScatterRequest,
    max_message: usize,
) -> io::Result<()> {
    if req.branches.len() > MAX_SEARCH_BRANCHES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "search scatter branch count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                    req.branches.len()
                ),
            ),
        ));
    }
    let bm25_entries = req
        .bm25_global_stats
        .as_deref()
        .map(bm25_global_stats_to_entries);
    if let Some(ref entries) = bm25_entries {
        if entries.len() > MAX_SEARCH_BRANCHES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "bm25 global stats entry count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                        entries.len()
                    ),
                ),
            ));
        }
        for entry in entries {
            if entry.stats.term_doc_freqs.len() > MAX_TERM_STATS_TERMS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "bm25 global stats term count {} exceeds maximum {MAX_TERM_STATS_TERMS}",
                            entry.stats.term_doc_freqs.len()
                        ),
                    ),
                ));
            }
        }
    }
    let header = WireSearchScatterHeader {
        database: req.database.clone(),
        table: req.table.clone(),
        user: req.user.clone(),
        catalog_version: req.catalog_version,
        branches: req.branches.clone(),
        bm25_global_stats: bm25_entries,
        pin_snapshot: req.pin_snapshot,
        snapshot_ttl_ms: req.snapshot_ttl_ms,
        compression: wire_compression_code(req.compression),
    };
    let header_json = serde_json::to_vec(&header)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let header_len = u32::try_from(header_json.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "search scatter header too large",
        )
    })?;
    let mut payload = Vec::with_capacity(1 + 4 + header_json.len() + 48);
    payload.push(REQUEST_SEARCH_SCATTER);
    payload.extend_from_slice(&header_len.to_be_bytes());
    payload.extend_from_slice(&header_json);
    append_settings(&mut payload, &req.settings)?;
    append_execution_identity(&mut payload, req.identity.as_ref());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Build the opening frame of a [`REQUEST_SEARCH_SCATTER`] response: `[STATUS_OK][u64 token][u16 branches]`. */
pub fn search_scatter_open_response(snapshot_token: u64, branch_count: u16) -> Vec<u8> {
    let mut payload = Vec::with_capacity(11);
    payload.push(STATUS_OK);
    payload.extend_from_slice(&snapshot_token.to_be_bytes());
    payload.extend_from_slice(&branch_count.to_be_bytes());
    payload
}

/**
 * Decode the opening frame of a [`REQUEST_SEARCH_SCATTER`] response into
 * `(snapshot_token, branch_count)`.
 *
 * # Errors
 *
 * Returns the peer's error on [`STATUS_ERROR`], or [`ErrorCode::ProtocolError`] when the
 * opening frame is malformed or announces more than [`MAX_SEARCH_BRANCHES`] branches.
 */
pub fn decode_search_scatter_open(payload: &[u8]) -> Result<(u64, u16), Error> {
    match payload.first().copied() {
        Some(STATUS_OK) if payload.len() == 11 => {
            let token = u64::from_be_bytes(payload[1..9].try_into().expect("8 bytes"));
            let branch_count = u16::from_be_bytes(payload[9..11].try_into().expect("2 bytes"));
            if usize::from(branch_count) > MAX_SEARCH_BRANCHES {
                return Err(Error::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "search scatter response branch count {branch_count} exceeds maximum {MAX_SEARCH_BRANCHES}"
                    ),
                ));
            }
            Ok((token, branch_count))
        }
        Some(STATUS_ERROR) => Err(decode_wire_error(&payload[1..], "search scatter")),
        _ => Err(Error::new(
            ErrorCode::ProtocolError,
            "invalid search scatter opening response",
        )),
    }
}

/**
 * Build one per-branch header frame for [`REQUEST_SEARCH_SCATTER`]:
 * `[STATUS_STREAM_HEADER][u16 branch_id][u8 has_row_locator][varint col_count][(name, type)...]`.
 *
 * # Errors
 *
 * Returns [`ErrorCode::ResponseTooLarge`] when the header exceeds `max_message`, or
 * [`ErrorCode::InternalError`] when `columns.len() != types.len()`.
 */
pub fn search_scatter_branch_header_response(
    branch_id: u16,
    has_row_locator: bool,
    columns: &[String],
    types: &[DataType],
    max_message: usize,
) -> Result<Vec<u8>, Error> {
    if types.len() != columns.len() {
        return Err(Error::internal(format!(
            "a search scatter branch header of {} columns has {} types",
            columns.len(),
            types.len()
        )));
    }
    let names: Vec<String> = types.iter().map(DataType::to_string).collect();
    let mut payload = Vec::with_capacity(64);
    payload.push(STATUS_STREAM_HEADER);
    payload.extend_from_slice(&branch_id.to_be_bytes());
    payload.push(u8::from(has_row_locator));
    write_varint(columns.len() as u64, &mut payload);
    for (name, ty) in columns.iter().zip(&names) {
        write_varint(name.len() as u64, &mut payload);
        payload.extend_from_slice(name.as_bytes());
        write_varint(ty.len() as u64, &mut payload);
        payload.extend_from_slice(ty.as_bytes());
    }
    if payload.len() > max_message {
        return Err(Error::new(
            ErrorCode::ResponseTooLarge,
            result_too_large(max_message),
        ));
    }
    Ok(payload)
}

/**
 * Decode the body after [`STATUS_STREAM_HEADER`] of one [`REQUEST_SEARCH_SCATTER`] branch
 * header frame into `(branch_id, has_row_locator, columns, types)`.
 */
pub fn decode_search_scatter_branch_header(
    body: &[u8],
) -> Option<(u16, bool, Vec<String>, Vec<DataType>)> {
    let (id_bytes, rest) = body.split_first_chunk::<2>()?;
    let (&locator_flag, rest) = rest.split_first()?;
    if locator_flag > 1 {
        return None;
    }
    let (columns, types) = decode_stream_header(rest)?;
    Some((
        u16::from_be_bytes(*id_bytes),
        locator_flag != 0,
        columns,
        types,
    ))
}

/**
 * Send a compact binary [`REQUEST_FETCH_BY_LOCATOR`] frame:
 * `[kind=54][u64 snapshot_token][u8 release_snapshot][u8 compression][u16 col_count][u32 col * N][u32 locator_count][(u64 container, u64 row) * M]`.
 *
 * # Errors
 *
 * Returns [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::InvalidArgument`] when
 * `columns.len() > MAX_TWO_PHASE_FETCH_COLUMNS` or `locators.len() > MAX_TWO_PHASE_FETCH_ROWS`,
 * or [`ErrorCode::RequestTooLarge`] when the encoded payload exceeds `max_message`.
 */
pub fn write_fetch_by_locator_with_limit(
    writer: &mut impl Write,
    req: &FetchByLocatorRequest,
    max_message: usize,
) -> io::Result<()> {
    if req.columns.len() > MAX_TWO_PHASE_FETCH_COLUMNS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "locator fetch column count {} exceeds maximum {MAX_TWO_PHASE_FETCH_COLUMNS}",
                    req.columns.len()
                ),
            ),
        ));
    }
    if req.locators.len() > MAX_TWO_PHASE_FETCH_ROWS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "locator fetch row count {} exceeds maximum {MAX_TWO_PHASE_FETCH_ROWS}",
                    req.locators.len()
                ),
            ),
        ));
    }
    let col_count = u16::try_from(req.columns.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many fetch columns"))?;
    let locator_count = u32::try_from(req.locators.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many fetch locators"))?;
    let total_len = 1 + 8 + 1 + 1 + 2 + req.columns.len() * 4 + 4 + req.locators.len() * 16;
    if total_len > max_message {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            Error::new(ErrorCode::RequestTooLarge, frame_too_large(max_message)),
        ));
    }
    let mut payload = Vec::with_capacity(total_len);
    payload.push(REQUEST_FETCH_BY_LOCATOR);
    payload.extend_from_slice(&req.snapshot_token.to_be_bytes());
    payload.push(u8::from(req.release_snapshot));
    payload.push(wire_compression_code(req.compression));
    payload.extend_from_slice(&col_count.to_be_bytes());
    for &col in &req.columns {
        payload.extend_from_slice(&col.to_be_bytes());
    }
    payload.extend_from_slice(&locator_count.to_be_bytes());
    for locator in &req.locators {
        payload.extend_from_slice(&locator.container.to_be_bytes());
        payload.extend_from_slice(&locator.row.to_be_bytes());
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/**
 * Send a [`REQUEST_SEARCH_RELEASE_SNAPSHOT`] frame (`[kind=55][u64 snapshot_token]`) to
 * idempotently release an unused pinned search snapshot lease on a worker shard.
 */
pub fn write_search_release_snapshot_with_limit(
    writer: &mut impl Write,
    snapshot_token: u64,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = [0u8; 9];
    payload[0] = REQUEST_SEARCH_RELEASE_SNAPSHOT;
    payload[1..9].copy_from_slice(&snapshot_token.to_be_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

pub(super) fn decode_search_term_stats(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let req: SearchTermStatsRequest =
        serde_json::from_slice(body).map_err(|_| invalid("invalid search term stats request"))?;
    validate_search_term_stats_request(&req)?;
    Ok(Request::SearchTermStats(Box::new(req)))
}

pub(super) fn decode_search_scatter(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let header_len =
        take_be_u32(&mut r).ok_or_else(|| invalid("invalid search scatter request"))? as usize;
    let (header_bytes, rest) = r
        .split_at_checked(header_len)
        .ok_or_else(|| invalid("invalid search scatter request"))?;
    let header: WireSearchScatterHeader = serde_json::from_slice(header_bytes)
        .map_err(|_| invalid("invalid search scatter header"))?;
    if header.branches.len() > MAX_SEARCH_BRANCHES {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "search scatter branch count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                header.branches.len()
            ),
        ));
    }
    let compression = wire_compression_from_code(header.compression)
        .ok_or_else(|| invalid("invalid search scatter compression"))?;
    let bm25_global_stats = if let Some(ref entries) = header.bm25_global_stats {
        if entries.len() > MAX_SEARCH_BRANCHES {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "bm25 global stats entry count {} exceeds maximum {MAX_SEARCH_BRANCHES}",
                    entries.len()
                ),
            ));
        }
        for entry in entries {
            if entry.stats.term_doc_freqs.len() > MAX_TERM_STATS_TERMS {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "bm25 global stats term count {} exceeds maximum {MAX_TERM_STATS_TERMS}",
                        entry.stats.term_doc_freqs.len()
                    ),
                ));
            }
        }
        Some(Arc::new(bm25_global_stats_from_entries(entries)))
    } else {
        None
    };
    let (settings, mut tail) = decode_query_settings(rest)?;
    let identity = decode_optional_execution_identity(&mut tail)?;
    if !tail.is_empty() {
        return Err(invalid("invalid search scatter trailing bytes"));
    }
    Ok(Request::SearchScatter(Box::new(SearchScatterRequest {
        database: header.database,
        table: header.table,
        user: header.user,
        catalog_version: header.catalog_version,
        branches: header.branches,
        settings,
        bm25_global_stats,
        pin_snapshot: header.pin_snapshot,
        snapshot_ttl_ms: header.snapshot_ttl_ms,
        compression,
        identity,
    })))
}

pub(super) fn decode_fetch_by_locator(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let snapshot_token =
        take_be_u64(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))?;
    let release_flag =
        take_u8(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))?;
    if release_flag > 1 {
        return Err(invalid("invalid fetch by locator release flag"));
    }
    let comp_code = take_u8(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))?;
    let compression = wire_compression_from_code(comp_code)
        .ok_or_else(|| invalid("invalid fetch by locator compression"))?;
    let col_count =
        take_be_u16(&mut r).ok_or_else(|| invalid("invalid fetch by locator request"))? as usize;
    if col_count > MAX_TWO_PHASE_FETCH_COLUMNS {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "locator fetch column count {col_count} exceeds maximum {MAX_TWO_PHASE_FETCH_COLUMNS}"
            ),
        ));
    }
    let cols_bytes_len = col_count
        .checked_mul(4)
        .ok_or_else(|| invalid("invalid fetch by locator request"))?;
    let (cols_bytes, mut after_cols) = r
        .split_at_checked(cols_bytes_len)
        .ok_or_else(|| invalid("invalid fetch by locator request"))?;
    let locator_count = take_be_u32(&mut after_cols)
        .ok_or_else(|| invalid("invalid fetch by locator request"))?
        as usize;
    if locator_count > MAX_TWO_PHASE_FETCH_ROWS {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "locator fetch row count {locator_count} exceeds maximum {MAX_TWO_PHASE_FETCH_ROWS}"
            ),
        ));
    }
    let expected_locator_bytes = locator_count
        .checked_mul(16)
        .ok_or_else(|| invalid("invalid fetch by locator request"))?;
    if after_cols.len() != expected_locator_bytes {
        return Err(invalid("invalid fetch by locator payload length"));
    }
    // All counts and exact byte lengths are verified before any heap allocation.
    let mut columns = Vec::with_capacity(col_count);
    for chunk in cols_bytes.as_chunks::<4>().0 {
        columns.push(u32::from_be_bytes(*chunk));
    }
    let mut locators = Vec::with_capacity(locator_count);
    for chunk in after_cols.as_chunks::<16>().0 {
        let container = u64::from_be_bytes(chunk[0..8].try_into().expect("8 bytes"));
        let row = u64::from_be_bytes(chunk[8..16].try_into().expect("8 bytes"));
        locators.push(RowLocator::new(container, row));
    }
    Ok(Request::FetchByLocator(Box::new(FetchByLocatorRequest {
        snapshot_token,
        release_snapshot: release_flag != 0,
        compression,
        columns,
        locators,
    })))
}

pub(super) fn decode_search_release_snapshot(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let snapshot_token =
        take_be_u64(&mut r).ok_or_else(|| invalid("invalid search release snapshot request"))?;
    if !r.is_empty() {
        return Err(invalid("invalid search release snapshot request"));
    }
    Ok(Request::SearchReleaseSnapshot { snapshot_token })
}
