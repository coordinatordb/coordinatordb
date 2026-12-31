/*!
 * Client session wire codecs: HELLO handshake, SQL queries, settings, bind
 * parameters, prepared statements, streaming inserts, imports, tab completion,
 * persisted client history, node health probes, and forwarded execution identity.
 */

use super::wire::{
    frame_too_large, push_short_str, read_short_str, take_be_u32, take_be_u64, take_byte,
    take_str_ref, take_u8, write_parts,
};
use super::{
    ClientMetadata, HELLO_FLAG_CAPABILITIES, MAX_FRAME, MIN_FRAME, MIN_PROTOCOL_VERSION,
    PROTOCOL_VERSION, REQUEST_COMPLETE, REQUEST_DEALLOCATE, REQUEST_EXECUTE, REQUEST_HELLO,
    REQUEST_HISTORY_APPEND, REQUEST_HISTORY_LOAD, REQUEST_IMPORT, REQUEST_INSERT,
    REQUEST_INSERT_DATA, REQUEST_INSERT_END, REQUEST_NODE_STATUS, REQUEST_PREPARE, REQUEST_QUERY,
    REQUEST_QUERY_PARAMS, REQUEST_QUERY_SETTINGS, REQUEST_QUERY_STREAM,
    REQUEST_QUERY_STREAM_SETTINGS, REQUEST_SHARD_INSERT, REQUEST_SHARD_QUERY,
    REQUEST_SHARD_QUERY_STREAM, Request, STATUS_OK, ServerHello,
};
use coordinator::{
    ClusterVersion, DataType, Error, ErrorCode, ParamValue, QueryParams, Value, WireCapabilities,
};
use coordinator_fileformat::value_codec;
use std::io::{self, Write};

/**
 * Send `sql` as a [`REQUEST_QUERY`] frame. The SQL is not copied: the kind byte and
 * the text go out in one vectored write.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when `sql`
 * is [`MAX_FRAME`] bytes or longer (the kind byte must fit too); nothing is written
 * then. Otherwise the writer's errors.
 *
 * # Examples
 *
 * ```text
 * write_query(&mut stream, "SELECT 1;")?;   // 00 00 00 0A  00 "SELECT 1;"
 * ```
 */
#[cfg(test)]
pub fn write_query(writer: &mut impl Write, sql: &str) -> io::Result<()> {
    write_query_with_limit(writer, sql, MAX_FRAME)
}

/** [`write_query`] with `max_message` as the payload ceiling. */
pub fn write_query_with_limit(
    writer: &mut impl Write,
    sql: &str,
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_QUERY], sql.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Append an optional [`coordinator::ExecutionIdentity`] to a wire payload. */
pub(super) fn append_execution_identity(
    payload: &mut Vec<u8>,
    identity: Option<&coordinator::ExecutionIdentity>,
) {
    match identity {
        None => payload.push(0),
        Some(id) => {
            payload.push(1);
            push_short_str(payload, &id.user);
            match &id.active_roles {
                coordinator::ActiveRoleSet::All => payload.push(0),
                coordinator::ActiveRoleSet::None => payload.push(1),
                coordinator::ActiveRoleSet::Named(roles) => {
                    payload.push(2);
                    payload.extend_from_slice(&(roles.len() as u32).to_be_bytes());
                    for role in roles {
                        push_short_str(payload, role);
                    }
                }
            }
            payload.extend_from_slice(&id.access_version.to_be_bytes());
        }
    }
}

/** Decode an optional [`coordinator::ExecutionIdentity`] from the head of `r` (empty = `None`). */
pub(super) fn decode_optional_execution_identity(
    r: &mut &[u8],
) -> Result<Option<coordinator::ExecutionIdentity>, Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid execution identity");
    if r.is_empty() {
        return Ok(None);
    }
    match take_u8(r) {
        Some(0) => Ok(None),
        Some(1) => {
            let user = take_str_ref(r).ok_or_else(invalid)?.to_owned();
            let active_roles = match take_u8(r) {
                Some(0) => coordinator::ActiveRoleSet::All,
                Some(1) => coordinator::ActiveRoleSet::None,
                Some(2) => {
                    let count = take_be_u32(r).ok_or_else(invalid)? as usize;
                    if count > 4096 {
                        return Err(invalid());
                    }
                    let mut roles = Vec::with_capacity(count.min(64));
                    for _ in 0..count {
                        roles.push(take_str_ref(r).ok_or_else(invalid)?.to_owned());
                    }
                    coordinator::ActiveRoleSet::Named(roles)
                }
                _ => return Err(invalid()),
            };
            let access_version = take_be_u64(r).ok_or_else(invalid)?;
            Ok(Some(coordinator::ExecutionIdentity {
                user,
                active_roles,
                access_version,
            }))
        }
        _ => Err(invalid()),
    }
}

/** Send a [`REQUEST_SHARD_QUERY`] frame executing `sql` under `identity` on a remote shard. */
pub fn write_shard_query_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 32);
    payload.push(REQUEST_SHARD_QUERY);
    append_execution_identity(&mut payload, identity);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_SHARD_QUERY_STREAM`] frame streaming `sql` under `identity` on a remote shard. */
pub fn write_shard_query_stream_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 32);
    payload.push(REQUEST_SHARD_QUERY_STREAM);
    append_execution_identity(&mut payload, identity);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send one statement and its typed request-level settings. */
pub fn write_query_settings_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 3);
    payload.push(REQUEST_QUERY_SETTINGS);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send one statement requesting framed streaming result batches. */
pub fn write_query_stream_with_limit(
    writer: &mut impl Write,
    sql: &str,
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_QUERY_STREAM], sql.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send one statement and typed request-level settings requesting framed streaming batches. */
pub fn write_query_stream_settings_with_limit(
    writer: &mut impl Write,
    sql: &str,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + settings.len() * 24 + 3);
    payload.push(REQUEST_QUERY_STREAM_SETTINGS);
    append_settings(&mut payload, settings)?;
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send one parameterized SQL statement with bound parameters and request settings. */
#[allow(dead_code)]
pub fn write_query_params_with_limit(
    writer: &mut impl Write,
    sql: &str,
    params: &QueryParams,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(sql.len() + 64);
    payload.push(REQUEST_QUERY_PARAMS);
    append_settings(&mut payload, settings)?;
    append_query_params(&mut payload, params)?;
    let sql_len = u32::try_from(sql.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "SQL text is too long"))?;
    payload.extend_from_slice(&sql_len.to_be_bytes());
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_PREPARE`] frame registering a session prepared statement. */
#[allow(dead_code)]
pub fn write_prepare_with_limit(
    writer: &mut impl Write,
    name: &str,
    param_types: &[&str],
    sql: &str,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(name.len() + sql.len() + 16);
    payload.push(REQUEST_PREPARE);
    push_short_str(&mut payload, name);
    let count = u16::try_from(param_types.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many PREPARE parameter types",
        )
    })?;
    payload.extend_from_slice(&count.to_be_bytes());
    for ty in param_types {
        push_short_str(&mut payload, ty);
    }
    payload.extend_from_slice(sql.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_EXECUTE`] frame running prepared `name` with typed parameters. */
#[allow(dead_code)]
pub fn write_execute_with_limit(
    writer: &mut impl Write,
    name: &str,
    params: &QueryParams,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(name.len() + 64);
    payload.push(REQUEST_EXECUTE);
    push_short_str(&mut payload, name);
    append_query_params(&mut payload, params)?;
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Send a [`REQUEST_DEALLOCATE`] frame dropping one prepared statement or all (`None`). */
#[allow(dead_code)]
pub fn write_deallocate_with_limit(
    writer: &mut impl Write,
    name: Option<&str>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(2 + name.map_or(0, str::len));
    payload.push(REQUEST_DEALLOCATE);
    match name {
        Some(name) => {
            payload.push(0);
            payload.extend_from_slice(name.as_bytes());
        }
        None => payload.push(1),
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/** Encode one [`ParamValue`] as tag (`0`=untyped NULL, `1`=typed RowBinary, `2`=typed NULL). */
#[allow(dead_code)]
fn append_param_value(payload: &mut Vec<u8>, param: &ParamValue) -> io::Result<()> {
    if param.value.is_null() {
        if let Some(ty) = &param.ty {
            payload.push(2);
            push_short_str(payload, &ty.to_string());
        } else {
            payload.push(0);
        }
        return Ok(());
    }
    let ty = param.data_type();
    let ty_name = ty.to_string();
    let mut encoded = Vec::new();
    value_codec::write_value(&ty, &param.value, &mut encoded)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let val_len = u32::try_from(encoded.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "encoded parameter value is too long",
        )
    })?;
    payload.push(1);
    push_short_str(payload, &ty_name);
    payload.extend_from_slice(&val_len.to_be_bytes());
    payload.extend_from_slice(&encoded);
    Ok(())
}

/** Encode [`QueryParams`] (positional values followed by named values). */
#[allow(dead_code)]
pub(super) fn append_query_params(payload: &mut Vec<u8>, params: &QueryParams) -> io::Result<()> {
    let pos_count = u32::try_from(params.positional.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many positional parameters",
        )
    })?;
    payload.extend_from_slice(&pos_count.to_be_bytes());
    for param in &params.positional {
        append_param_value(payload, param)?;
    }
    let named_count = u32::try_from(params.named.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many named parameters"))?;
    payload.extend_from_slice(&named_count.to_be_bytes());
    for (name, param) in &params.named {
        push_short_str(payload, name);
        append_param_value(payload, param)?;
    }
    Ok(())
}

/** Decode one [`ParamValue`] from wire bytes. */
fn decode_param_value(rest: &mut &[u8]) -> Result<ParamValue, Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid query parameter payload");
    let tag = take_byte(rest).ok_or_else(invalid)?;
    match tag {
        0 => Ok(ParamValue::untyped(Value::Null)),
        2 => {
            let ty_name = read_short_str(rest).ok_or_else(invalid)?;
            let ty = DataType::from_name(&ty_name).map_err(|_| invalid())?;
            Ok(ParamValue::typed(Value::Null, ty))
        }
        1 => {
            let ty_name = read_short_str(rest).ok_or_else(invalid)?;
            let ty = DataType::from_name(&ty_name).map_err(|_| invalid())?;
            let (len_bytes, after_len) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
            let len = u32::from_be_bytes(*len_bytes) as usize;
            let (mut val_bytes, after_val) = after_len.split_at_checked(len).ok_or_else(invalid)?;
            let value = value_codec::read_value(&ty, &mut val_bytes).map_err(|_| invalid())?;
            if !val_bytes.is_empty() {
                return Err(invalid());
            }
            *rest = after_val;
            Ok(ParamValue::typed(value, ty))
        }
        _ => Err(invalid()),
    }
}

/** Hard ceiling on positional + named bind parameters decoded from a single native TCP frame. */
const MAX_QUERY_PARAMS: usize = 65_535;

/** Decode [`QueryParams`] from wire bytes. */
pub(super) fn decode_query_params(rest: &mut &[u8]) -> Result<QueryParams, Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid query parameters payload");
    let (pos_bytes, after_pos) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
    *rest = after_pos;
    let pos_count = u32::from_be_bytes(*pos_bytes) as usize;
    if pos_count > MAX_QUERY_PARAMS {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!("too many positional query parameters ({pos_count} > {MAX_QUERY_PARAMS})"),
        ));
    }
    let mut positional = Vec::with_capacity(pos_count.min(256));
    for _ in 0..pos_count {
        positional.push(decode_param_value(rest)?);
    }
    let (named_bytes, after_named) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
    *rest = after_named;
    let named_count = u32::from_be_bytes(*named_bytes) as usize;
    if named_count > MAX_QUERY_PARAMS || pos_count.saturating_add(named_count) > MAX_QUERY_PARAMS {
        return Err(Error::new(
            ErrorCode::ProtocolError,
            format!(
                "too many query parameters ({} > {MAX_QUERY_PARAMS})",
                pos_count.saturating_add(named_count)
            ),
        ));
    }
    let mut named = std::collections::HashMap::with_capacity(named_count.min(256));
    for _ in 0..named_count {
        let name = read_short_str(rest).ok_or_else(invalid)?;
        let value = decode_param_value(rest)?;
        named.insert(name, value);
    }
    Ok(QueryParams {
        positional,
        declared_types: Vec::new(),
        named,
        resolve_bare_identifiers: false,
    })
}

/** Begin a streaming INSERT, then use `write_insert_data` and `write_insert_end`. */
pub fn write_insert_with_limit(
    writer: &mut impl Write,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(prefix.len() + format.len() + settings.len() * 24 + 5);
    payload.push(REQUEST_INSERT);
    append_settings(&mut payload, settings)?;
    let length = u16::try_from(format.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "format name is too long"))?;
    payload.extend_from_slice(&length.to_be_bytes());
    payload.extend_from_slice(format.as_bytes());
    payload.extend_from_slice(prefix.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

/**
 * Begin a shard-forwarded streaming `INSERT` (`REQUEST_SHARD_INSERT`) carrying optional
 * end-user [`coordinator::ExecutionIdentity`], then send `write_insert_data` and `write_insert_end`.
 */
pub fn write_shard_insert_with_limit(
    writer: &mut impl Write,
    prefix: &str,
    format: &str,
    settings: &[coordinator_sql::Setting],
    identity: Option<&coordinator::ExecutionIdentity>,
    max_message: usize,
) -> io::Result<()> {
    let mut payload = Vec::with_capacity(prefix.len() + format.len() + settings.len() * 24 + 32);
    payload.push(REQUEST_SHARD_INSERT);
    append_execution_identity(&mut payload, identity);
    append_settings(&mut payload, settings)?;
    let length = u16::try_from(format.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "format name is too long"))?;
    payload.extend_from_slice(&length.to_be_bytes());
    payload.extend_from_slice(format.as_bytes());
    payload.extend_from_slice(prefix.as_bytes());
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

pub fn write_insert_data(
    writer: &mut impl Write,
    data: &[u8],
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_INSERT_DATA], data],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

pub fn write_insert_end(writer: &mut impl Write, max_message: usize) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_INSERT_END]],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Import an uploaded file through the same native session as ordinary SQL. */
pub fn write_import_with_limit(
    writer: &mut impl Write,
    upload: &str,
    max_message: usize,
) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_IMPORT], upload.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

pub(super) fn append_settings(
    payload: &mut Vec<u8>,
    settings: &[coordinator_sql::Setting],
) -> io::Result<()> {
    let invalid = |message: &str| io::Error::new(io::ErrorKind::InvalidInput, message.to_owned());
    let count = u16::try_from(settings.len()).map_err(|_| invalid("too many query settings"))?;
    payload.extend_from_slice(&count.to_be_bytes());
    for setting in settings {
        let name = setting.name.as_bytes();
        let length =
            u16::try_from(name.len()).map_err(|_| invalid("query setting name is too long"))?;
        if length & 0xC000 != 0 {
            return Err(invalid("query setting name is too long"));
        }
        match &setting.value {
            coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                value: coordinator_sql::NumberValue::UInt64(value),
                ..
            }) => {
                payload.extend_from_slice(&length.to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                value: coordinator_sql::NumberValue::Float64(value),
                ..
            }) => {
                if !value.is_finite() {
                    return Err(invalid("query setting float must be finite"));
                }
                payload.extend_from_slice(&(length | 0x4000).to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            coordinator_sql::Literal::Text(text) => {
                let value_length = u32::try_from(text.len())
                    .map_err(|_| invalid("query setting text is too long"))?;
                payload.extend_from_slice(&(length | 0x8000).to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value_length.to_be_bytes());
                payload.extend_from_slice(text.as_bytes());
            }
            coordinator_sql::Literal::True | coordinator_sql::Literal::False => {
                let value = u64::from(matches!(setting.value, coordinator_sql::Literal::True));
                payload.extend_from_slice(&length.to_be_bytes());
                payload.extend_from_slice(name);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            _ => {
                return Err(invalid(
                    "query setting must be an unsigned integer, finite float, or text",
                ));
            }
        }
    }
    Ok(())
}

/**
 * Send a [`REQUEST_HELLO`] frame selecting `database` for this client session.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when the
 * payload exceeds [`MAX_FRAME`]; nothing is written then. Otherwise the writer's
 * errors.
 *
 * # Examples
 *
 * ```text
 * write_hello_with_metadata(&mut stream, "cli", "0.1.0", "default", "", "default", metadata)?;
 * ```
 */
/** Write a hello with default flags (`0`) and the client metadata exposed by `system.running_queries`. */
pub fn write_hello_with_metadata(
    writer: &mut impl Write,
    client_name: &str,
    client_version: &str,
    user: &str,
    password: &str,
    database: &str,
    metadata: ClientMetadata<'_>,
) -> io::Result<()> {
    write_hello_with_flags(
        writer,
        0,
        client_name,
        client_version,
        user,
        password,
        database,
        metadata,
    )
}

/**
 * Select the highest mutually supported protocol version in `[client_min..=client_max] ∩
 * [server_min..=server_max]`, or `None` when the ranges do not overlap.
 */
pub const fn negotiate_protocol(
    client_min: u32,
    client_max: u32,
    server_min: u32,
    server_max: u32,
) -> Option<u32> {
    if client_min > client_max || server_min > server_max {
        return None;
    }
    let lo = if client_min > server_min {
        client_min
    } else {
        server_min
    };
    let hi = if client_max < server_max {
        client_max
    } else {
        server_max
    };
    if lo <= hi { Some(hi) } else { None }
}

/**
 * Write a v24+ negotiated hello with explicit session `flags` (e.g. [`HELLO_FLAG_LOCAL_ONLY`]).
 *
 * Automatically sets [`HELLO_FLAG_CAPABILITIES`] and appends `min_protocol`,
 * `capabilities`, and a forward-compatible empty TLV extension count.
 */
#[allow(clippy::too_many_arguments)]
pub fn write_hello_with_flags(
    writer: &mut impl Write,
    flags: u8,
    client_name: &str,
    client_version: &str,
    user: &str,
    password: &str,
    database: &str,
    metadata: ClientMetadata<'_>,
) -> io::Result<()> {
    write_hello_versioned(
        writer,
        PROTOCOL_VERSION,
        MIN_PROTOCOL_VERSION,
        WireCapabilities::CURRENT,
        flags | HELLO_FLAG_CAPABILITIES,
        client_name,
        client_version,
        user,
        password,
        database,
        metadata,
    )
}

/**
 * Write a legacy protocol v23 (`0.1.49`) hello with explicit session `flags`.
 *
 * Used automatically as a one-step downgrade fallback when a v24 client or cluster peer
 * connects to a pre-negotiation v23 server during a rolling upgrade.
 */
#[allow(clippy::too_many_arguments)]
pub fn write_hello_v23_with_flags(
    writer: &mut impl Write,
    flags: u8,
    client_name: &str,
    client_version: &str,
    user: &str,
    password: &str,
    database: &str,
    metadata: ClientMetadata<'_>,
) -> io::Result<()> {
    write_hello_versioned(
        writer,
        23,
        23,
        WireCapabilities::V23_DEFAULT,
        flags & !HELLO_FLAG_CAPABILITIES,
        client_name,
        client_version,
        user,
        password,
        database,
        metadata,
    )
}

#[allow(clippy::too_many_arguments)]
fn write_hello_versioned(
    writer: &mut impl Write,
    protocol: u32,
    min_protocol: u32,
    capabilities: WireCapabilities,
    flags: u8,
    client_name: &str,
    client_version: &str,
    user: &str,
    password: &str,
    database: &str,
    metadata: ClientMetadata<'_>,
) -> io::Result<()> {
    let length = |text: &str, what: &str| {
        u16::try_from(text.len())
            .map(|length| length.to_be_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("{what} is too long")))
    };
    let version_len = length(client_version, "Client version")?;
    let name_len = length(client_name, "Client name")?;
    let os_user_len = length(metadata.os_user, "OS user")?;
    let hostname_len = length(metadata.client_hostname, "Client hostname")?;
    let agent_len = length(metadata.client_agent, "Client agent")?;
    let user_len = length(user, "User")?;
    let password_len = length(password, "Password")?;
    let mut body = Vec::with_capacity(84 + user.len() + password.len() + database.len());
    body.push(REQUEST_HELLO);
    body.extend_from_slice(&protocol.to_be_bytes());
    body.push(flags);
    body.extend_from_slice(&version_len);
    body.extend_from_slice(client_version.as_bytes());
    body.extend_from_slice(&name_len);
    body.extend_from_slice(client_name.as_bytes());
    body.extend_from_slice(&os_user_len);
    body.extend_from_slice(&hostname_len);
    body.extend_from_slice(&agent_len);
    body.extend_from_slice(&metadata.client_revision.to_be_bytes());
    body.extend_from_slice(metadata.os_user.as_bytes());
    body.extend_from_slice(metadata.client_hostname.as_bytes());
    body.extend_from_slice(metadata.client_agent.as_bytes());
    body.extend_from_slice(&user_len);
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(&password_len);
    body.extend_from_slice(password.as_bytes());
    if protocol >= 24 {
        let db_len = length(database, "Database")?;
        body.extend_from_slice(&db_len);
        body.extend_from_slice(database.as_bytes());
        body.extend_from_slice(&min_protocol.to_be_bytes());
        body.extend_from_slice(&capabilities.bits().to_be_bytes());
        // Zero TLV extension pairs in protocol v24; reserved for forward-compatible additions.
        body.extend_from_slice(&0u16.to_be_bytes());
    } else {
        body.extend_from_slice(database.as_bytes());
    }
    write_parts(writer, &[&body], ErrorCode::RequestTooLarge, MAX_FRAME)
}

/** Send a [`REQUEST_NODE_STATUS`] probe frame. */
pub fn write_node_status(writer: &mut impl Write) -> io::Result<()> {
    write_parts(
        writer,
        &[&[REQUEST_NODE_STATUS]],
        ErrorCode::RequestTooLarge,
        MAX_FRAME,
    )
}

/**
 * Send a [`REQUEST_COMPLETE`] frame for the word that ends at byte offset `cursor`
 * of `text`.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when the
 * payload (5 bytes + `text`) exceeds [`MAX_FRAME`]; nothing is written then.
 * Otherwise the writer's errors.
 *
 * # Examples
 *
 * ```text
 * write_completion_request(&mut stream, "SELECT * FROM us", 16)?;
 * // 00 00 00 15  01 00 00 00 10 "SELECT * FROM us"
 * ```
 */
#[cfg(test)]
pub fn write_completion_request(
    writer: &mut impl Write,
    text: &str,
    cursor: usize,
) -> io::Result<()> {
    write_completion_request_with_limit(writer, text, cursor, MAX_FRAME)
}

/** [`write_completion_request`] with `max_message` as the payload ceiling. */
pub fn write_completion_request_with_limit(
    writer: &mut impl Write,
    text: &str,
    cursor: usize,
    max_message: usize,
) -> io::Result<()> {
    // A text that fits in a frame has a length below 2^32, so any valid cursor fits
    // in u32; a larger one is rejected by the size check below together with `text`.
    let cursor = u32::try_from(cursor).unwrap_or(u32::MAX).to_be_bytes();
    write_parts(
        writer,
        &[&[REQUEST_COMPLETE], &cursor, text.as_bytes()],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/** Send a [`REQUEST_HISTORY_LOAD`] frame asking for at most `limit` newest entries. */
pub fn write_history_load_with_limit(
    writer: &mut impl Write,
    limit: usize,
    max_message: usize,
) -> io::Result<()> {
    let limit = u32::try_from(limit).unwrap_or(u32::MAX).to_be_bytes();
    write_parts(
        writer,
        &[&[REQUEST_HISTORY_LOAD], &limit],
        ErrorCode::RequestTooLarge,
        max_message,
    )
}

/**
 * Send a [`REQUEST_HISTORY_APPEND`] frame with `entries` in chronological order.
 *
 * # Errors
 *
 * [`io::ErrorKind::InvalidInput`] wrapping [`ErrorCode::RequestTooLarge`] when the
 * encoded payload exceeds `max_message`; nothing is written then.
 */
pub fn write_history_append_with_limit(
    writer: &mut impl Write,
    entries: &[String],
    max_message: usize,
) -> io::Result<()> {
    let total = 1usize
        .saturating_add(4)
        .saturating_add(entries.iter().map(|e| 4usize.saturating_add(e.len())).sum());
    if total > max_message {
        let error = Error::new(ErrorCode::RequestTooLarge, frame_too_large(max_message));
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    let count = u32::try_from(entries.len()).unwrap_or(u32::MAX);
    let mut payload = Vec::with_capacity(total);
    payload.push(REQUEST_HISTORY_APPEND);
    payload.extend_from_slice(&count.to_be_bytes());
    for entry in entries {
        payload.extend_from_slice(&(entry.len() as u32).to_be_bytes());
        payload.extend_from_slice(entry.as_bytes());
    }
    write_parts(writer, &[&payload], ErrorCode::RequestTooLarge, max_message)
}

pub(super) fn decode_query_settings(
    mut body: &[u8],
) -> Result<(Vec<coordinator_sql::Setting>, &[u8]), Error> {
    let invalid = || Error::new(ErrorCode::ProtocolError, "invalid query settings request");
    let (count, rest) = body.split_first_chunk::<2>().ok_or_else(invalid)?;
    body = rest;
    let count = u16::from_be_bytes(*count) as usize;
    let mut settings = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let (length, rest) = body.split_first_chunk::<2>().ok_or_else(invalid)?;
        let raw_length = u16::from_be_bytes(*length);
        let tag = raw_length & 0xC000;
        let name_len = (raw_length & 0x3FFF) as usize;
        let (name, rest) = rest.split_at_checked(name_len).ok_or_else(invalid)?;
        let name = std::str::from_utf8(name).map_err(|_| invalid())?;
        match tag {
            0x8000 => {
                let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
                let (text, rest) = rest
                    .split_at_checked(u32::from_be_bytes(*length) as usize)
                    .ok_or_else(invalid)?;
                let text = std::str::from_utf8(text).map_err(|_| invalid())?;
                settings.push(coordinator_sql::Setting {
                    name: name.to_owned(),
                    value: coordinator_sql::Literal::Text(text.to_owned()),
                });
                body = rest;
            }
            0x4000 => {
                let (bytes, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let value = f64::from_be_bytes(*bytes);
                if !value.is_finite() {
                    return Err(invalid());
                }
                settings.push(coordinator_sql::Setting {
                    name: name.to_owned(),
                    value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                        text: value.to_string(),
                        value: coordinator_sql::NumberValue::Float64(value),
                    }),
                });
                body = rest;
            }
            0x0000 => {
                let (value, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let value = u64::from_be_bytes(*value);
                settings.push(coordinator_sql::Setting {
                    name: name.to_owned(),
                    value: coordinator_sql::Literal::Number(coordinator_sql::NumberLiteral {
                        text: value.to_string(),
                        value: coordinator_sql::NumberValue::UInt64(value),
                    }),
                });
                body = rest;
            }
            _ => return Err(invalid()),
        }
    }
    Ok((settings, body))
}

/** Current binary schema version of [`NodeStatusPayload`]. */
pub const NODE_STATUS_VERSION: u8 = 1;
/** Flag bit in [`NodeStatusPayload`]: this server is currently read-only. */
pub const NODE_STATUS_FLAG_READONLY: u8 = 0x01;
/** Flag bit in [`NodeStatusPayload`]: this server is draining for graceful shutdown or upgrade. */
pub const NODE_STATUS_FLAG_DRAINING: u8 = 0x02;

/** Extensible status payload returned in response to [`REQUEST_NODE_STATUS`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatusPayload {
    pub free_bytes: u64,
    pub total_bytes: u64,
    pub readonly: bool,
    pub draining: bool,
    pub node_id: String,
    pub server_version: String,
    /** Forward-compatible extension key/value pairs (e.g. zone, protocol/cluster versions). */
    pub extra: Vec<(String, String)>,
}

/** Build the extensible success response to [`REQUEST_NODE_STATUS`]. */
pub fn node_status_response(status: &NodeStatusPayload) -> Vec<u8> {
    let mut payload = Vec::with_capacity(
        32 + status.node_id.len() + status.server_version.len() + status.extra.len() * 16,
    );
    payload.push(STATUS_OK);
    payload.push(NODE_STATUS_VERSION);
    payload.extend_from_slice(&status.free_bytes.to_be_bytes());
    payload.extend_from_slice(&status.total_bytes.to_be_bytes());
    let mut flags = 0u8;
    if status.readonly {
        flags |= NODE_STATUS_FLAG_READONLY;
    }
    if status.draining {
        flags |= NODE_STATUS_FLAG_DRAINING;
    }
    payload.push(flags);
    push_short_str(&mut payload, &status.node_id);
    push_short_str(&mut payload, &status.server_version);
    let extra_count = u16::try_from(status.extra.len()).unwrap_or(u16::MAX);
    payload.extend_from_slice(&extra_count.to_be_bytes());
    for (k, v) in status.extra.iter().take(usize::from(extra_count)) {
        push_short_str(&mut payload, k);
        push_short_str(&mut payload, v);
    }
    payload
}

/** Decode the body after [`STATUS_OK`] of a [`REQUEST_NODE_STATUS`] response. */
pub fn decode_node_status(body: &[u8]) -> Option<NodeStatusPayload> {
    if body.len() < 18 {
        return None;
    }
    let version = body[0];
    if version != NODE_STATUS_VERSION {
        return None;
    }
    let free_bytes = u64::from_be_bytes(body[1..9].try_into().ok()?);
    let total_bytes = u64::from_be_bytes(body[9..17].try_into().ok()?);
    let flags = body[17];
    let mut rest = &body[18..];
    let node_id = read_short_str(&mut rest)?;
    let server_version = read_short_str(&mut rest)?;
    if rest.len() < 2 {
        return None;
    }
    let extra_count = u16::from_be_bytes([rest[0], rest[1]]) as usize;
    rest = &rest[2..];
    let mut extra = Vec::with_capacity(extra_count.min(64));
    for _ in 0..extra_count {
        let k = read_short_str(&mut rest)?;
        let v = read_short_str(&mut rest)?;
        extra.push((k, v));
    }
    Some(NodeStatusPayload {
        free_bytes,
        total_bytes,
        readonly: (flags & NODE_STATUS_FLAG_READONLY) != 0,
        draining: (flags & NODE_STATUS_FLAG_DRAINING) != 0,
        node_id,
        server_version,
        extra,
    })
}

/**
 * Build a success response to [`REQUEST_HELLO`] using the current [`PROTOCOL_VERSION`]
 * and [`WireCapabilities::CURRENT`].
 */
#[cfg(test)]
pub fn hello_response(server_version: &str, database: &str, max_message_size: u32) -> Vec<u8> {
    hello_response_negotiated(
        PROTOCOL_VERSION,
        WireCapabilities::CURRENT,
        None,
        server_version,
        database,
        max_message_size,
    )
}

/**
 * Build a version-negotiated success response to [`REQUEST_HELLO`].
 *
 * When `negotiated_protocol < 24` (e.g. legacy v23 clients/peers), emits the exact
 * legacy wire layout so existing v23 decoders parse it without modification. When
 * `negotiated_protocol >= 24`, emits length-prefixed `database`, the negotiated
 * capability mask, the optional active `cluster_version`, and a forward-compatible TLV
 * extension count.
 */
pub fn hello_response_negotiated(
    negotiated_protocol: u32,
    capabilities: WireCapabilities,
    cluster_version: Option<ClusterVersion>,
    server_version: &str,
    database: &str,
    max_message_size: u32,
) -> Vec<u8> {
    let ver_len = u16::try_from(server_version.len()).unwrap_or(u16::MAX);
    let ver_bytes = &server_version.as_bytes()[..usize::from(ver_len)];
    let mut payload = Vec::with_capacity(32 + ver_bytes.len() + database.len());
    payload.push(STATUS_OK);
    payload.extend_from_slice(&negotiated_protocol.to_be_bytes());
    payload.extend_from_slice(&max_message_size.to_be_bytes());
    payload.extend_from_slice(&ver_len.to_be_bytes());
    payload.extend_from_slice(ver_bytes);
    if negotiated_protocol >= 24 {
        let db_len = u16::try_from(database.len()).unwrap_or(u16::MAX);
        let db_bytes = &database.as_bytes()[..usize::from(db_len)];
        payload.extend_from_slice(&db_len.to_be_bytes());
        payload.extend_from_slice(db_bytes);
        payload.extend_from_slice(&capabilities.bits().to_be_bytes());
        let cv_text = cluster_version.map(|v| v.to_string()).unwrap_or_default();
        push_short_str(&mut payload, &cv_text);
        // Zero TLV extension pairs in protocol v24; reserved for forward-compatible additions.
        payload.extend_from_slice(&0u16.to_be_bytes());
    } else {
        payload.extend_from_slice(database.as_bytes());
    }
    payload
}

/**
 * Decode the body of a successful hello response (everything after the
 * [`STATUS_OK`] byte), supporting both legacy v23 and negotiated v24+ layouts.
 */
pub fn decode_hello(body: &[u8]) -> Option<ServerHello<'_>> {
    let (protocol, body) = body.split_first_chunk::<4>()?;
    let protocol = u32::from_be_bytes(*protocol);
    let (max_message_size, body) = body.split_first_chunk::<4>()?;
    let max_message_size = u32::from_be_bytes(*max_message_size);
    if (max_message_size as usize) < MIN_FRAME {
        return None;
    }
    let (length, body) = body.split_first_chunk::<2>()?;
    let (version, rest) = body.split_at_checked(usize::from(u16::from_be_bytes(*length)))?;
    let version = std::str::from_utf8(version).ok()?;
    if protocol < 24 {
        return Some(ServerHello {
            protocol,
            max_message_size,
            version,
            database: std::str::from_utf8(rest).ok()?,
            capabilities: WireCapabilities::default_for_protocol(protocol),
            cluster_version: None,
        });
    }
    if protocol > PROTOCOL_VERSION {
        return Some(ServerHello {
            protocol,
            max_message_size,
            version,
            database: "",
            capabilities: WireCapabilities::EMPTY,
            cluster_version: None,
        });
    }
    let (db_len, rest) = rest.split_first_chunk::<2>()?;
    let (database, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*db_len)))?;
    let database = std::str::from_utf8(database).ok()?;
    let (cap_bits, rest) = rest.split_first_chunk::<8>()?;
    let capabilities = WireCapabilities::from_bits(u64::from_be_bytes(*cap_bits));
    let (cv_len, rest) = rest.split_first_chunk::<2>()?;
    let (cv_bytes, mut rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*cv_len)))?;
    let cv_text = std::str::from_utf8(cv_bytes).ok()?;
    let cluster_version = if cv_text.is_empty() {
        None
    } else {
        Some(ClusterVersion::parse_str(cv_text).ok()?)
    };
    let (ext_count, tail) = rest.split_first_chunk::<2>()?;
    rest = tail;
    for _ in 0..u16::from_be_bytes(*ext_count) {
        let _k = read_short_str(&mut rest)?;
        let _v = read_short_str(&mut rest)?;
    }
    Some(ServerHello {
        protocol,
        max_message_size,
        version,
        database,
        capabilities,
        cluster_version,
    })
}

/**
 * Build the success response to a [`REQUEST_COMPLETE`]: [`STATUS_OK`], the 4-byte
 * big-endian `start` offset, and the `candidates` separated by `\n`.
 *
 * A candidate never contains `\n` (the completer skips names with control
 * characters). Candidates that would push the payload past [`MAX_FRAME`] are left
 * out, so the payload always fits in one frame.
 *
 * # Examples
 *
 * ```text
 * completion_response(14, &["users", "usage"]) -> 00  00 00 00 0E  "users\nusage"
 * completion_response(3, &[])                  -> 00  00 00 00 03
 * ```
 */
#[cfg(test)]
pub fn completion_response(start: usize, candidates: &[String]) -> Vec<u8> {
    completion_response_with_limit(start, candidates, MAX_FRAME)
}

/** [`completion_response`] with `max_message` as the payload ceiling. */
pub fn completion_response_with_limit(
    start: usize,
    candidates: &[String],
    max_message: usize,
) -> Vec<u8> {
    let start = u32::try_from(start).expect("a completion offset lies inside a frame");
    let length = 5 + candidates
        .iter()
        .map(|candidate| candidate.len() + 1)
        .sum::<usize>();
    let mut payload = Vec::with_capacity(length.min(max_message));
    payload.push(STATUS_OK);
    payload.extend_from_slice(&start.to_be_bytes());
    for (index, candidate) in candidates.iter().enumerate() {
        debug_assert!(
            !candidate.contains('\n'),
            "a completion candidate contains a newline"
        );
        let separator = usize::from(index != 0);
        if payload.len() + separator + candidate.len() > max_message {
            break;
        }
        if separator == 1 {
            payload.push(b'\n');
        }
        payload.extend_from_slice(candidate.as_bytes());
    }
    payload
}

/**
 * Decode the body of a successful completion response (everything after the
 * [`STATUS_OK`] byte).
 *
 * # Returns
 *
 * The offset where the replaced word starts and the candidates, or `None` when the
 * body is shorter than the offset or not UTF-8.
 *
 * # Examples
 *
 * ```text
 * decode_completion(b"\x00\x00\x00\x0Eusers\nusage") -> Some((14, ["users", "usage"]))
 * decode_completion(b"\x00\x00\x00\x03")             -> Some((3, []))
 * ```
 */
pub fn decode_completion(body: &[u8]) -> Option<(usize, Vec<&str>)> {
    let (start, candidates) = body.split_first_chunk::<4>()?;
    let candidates = std::str::from_utf8(candidates).ok()?;
    let candidates = if candidates.is_empty() {
        Vec::new()
    } else {
        candidates.split('\n').collect()
    };
    Some((u32::from_be_bytes(*start) as usize, candidates))
}

/**
 * Build the success response to [`REQUEST_HISTORY_LOAD`]: [`STATUS_OK`], the 4-byte
 * big-endian entry count, then length-prefixed UTF-8 entries oldest first.
 *
 * If all `entries` do not fit in `max_message`, the oldest entries are dropped so the
 * newest suffix fits in one frame.
 */
pub fn history_response_with_limit(entries: &[String], max_message: usize) -> Vec<u8> {
    let mut used = 5usize; // STATUS_OK + count
    let mut start = entries.len();
    for (idx, entry) in entries.iter().enumerate().rev() {
        let needed = 4usize.saturating_add(entry.len());
        if used.saturating_add(needed) > max_message {
            break;
        }
        used += needed;
        start = idx;
    }
    let kept = &entries[start..];
    let mut payload = Vec::with_capacity(used);
    payload.push(STATUS_OK);
    payload.extend_from_slice(&(kept.len() as u32).to_be_bytes());
    for entry in kept {
        payload.extend_from_slice(&(entry.len() as u32).to_be_bytes());
        payload.extend_from_slice(entry.as_bytes());
    }
    payload
}

/** Build the success response to [`REQUEST_HISTORY_APPEND`]: a single [`STATUS_OK`] byte. */
pub fn history_append_response() -> Vec<u8> {
    vec![STATUS_OK]
}

/**
 * Decode a length-prefixed list of UTF-8 history entries (used for both
 * [`REQUEST_HISTORY_APPEND`] bodies and [`REQUEST_HISTORY_LOAD`] response bodies).
 */
pub fn decode_history(body: &[u8]) -> Option<Vec<&str>> {
    let (count, mut rest) = body.split_first_chunk::<4>()?;
    let count = u32::from_be_bytes(*count) as usize;
    // Each entry occupies at least 4 bytes for its length prefix.
    if count > rest.len() / 4 {
        return None;
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let (len, tail) = rest.split_first_chunk::<4>()?;
        let len = u32::from_be_bytes(*len) as usize;
        let (raw, tail) = tail.split_at_checked(len)?;
        entries.push(std::str::from_utf8(raw).ok()?);
        rest = tail;
    }
    rest.is_empty().then_some(entries)
}

pub(super) fn decode_query_params_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    let (settings, mut rest) = decode_query_settings(body)?;
    let params = decode_query_params(&mut rest)?;
    let (sql_len, rest) = rest
        .split_first_chunk::<4>()
        .ok_or_else(|| invalid("invalid parameterized query request"))?;
    let sql_len = u32::from_be_bytes(*sql_len) as usize;
    let (sql_bytes, tail) = rest
        .split_at_checked(sql_len)
        .ok_or_else(|| invalid("invalid parameterized query request"))?;
    if !tail.is_empty() {
        return Err(invalid("invalid parameterized query request"));
    }
    Ok(Request::QueryParams {
        sql: text(sql_bytes)?,
        params,
        settings,
    })
}

pub(super) fn decode_prepare_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    let mut r = body;
    let name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid prepare request"))?;
    let (count_bytes, after_count) = r
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid prepare request"))?;
    r = after_count;
    let count = u16::from_be_bytes(*count_bytes) as usize;
    let mut param_types = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        param_types.push(take_str_ref(&mut r).ok_or_else(|| invalid("invalid prepare request"))?);
    }
    Ok(Request::Prepare {
        name,
        param_types,
        sql: text(r)?,
    })
}

pub(super) fn decode_execute_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let mut r = body;
    let name = take_str_ref(&mut r).ok_or_else(|| invalid("invalid execute request"))?;
    let params = decode_query_params(&mut r)?;
    if !r.is_empty() {
        return Err(invalid("invalid execute request"));
    }
    Ok(Request::Execute { name, params })
}

pub(super) fn decode_deallocate_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    let (&flag, rest) = body
        .split_first()
        .ok_or_else(|| invalid("invalid deallocate request"))?;
    match flag {
        0 => Ok(Request::Deallocate {
            name: Some(text(rest)?),
        }),
        1 if rest.is_empty() => Ok(Request::Deallocate { name: None }),
        _ => Err(invalid("invalid deallocate request")),
    }
}

pub(super) fn decode_insert_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    let (settings, body) = decode_query_settings(body)?;
    let (length, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid insert request"))?;
    let (format, prefix) = body
        .split_at_checked(u16::from_be_bytes(*length) as usize)
        .ok_or_else(|| invalid("invalid insert request"))?;
    Ok(Request::Insert {
        prefix: text(prefix)?,
        format: text(format)?,
        settings,
    })
}

pub(super) fn decode_shard_insert_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    let mut r = body;
    let identity = decode_optional_execution_identity(&mut r)?;
    let (settings, body) = decode_query_settings(r)?;
    let (length, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid shard insert request"))?;
    let (format, prefix) = body
        .split_at_checked(u16::from_be_bytes(*length) as usize)
        .ok_or_else(|| invalid("invalid shard insert request"))?;
    Ok(Request::ShardInsert {
        prefix: text(prefix)?,
        format: text(format)?,
        settings,
        identity,
    })
}

pub(super) fn decode_complete_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let text = |bytes| std::str::from_utf8(bytes).map_err(|_| invalid("SQL must be UTF-8"));
    let (cursor, body) = body
        .split_first_chunk::<4>()
        .ok_or_else(|| invalid("invalid completion request"))?;
    let cursor = u32::from_be_bytes(*cursor) as usize;
    let text = text(body)?;
    if !text.is_char_boundary(cursor) {
        return Err(invalid("invalid completion request"));
    }
    Ok(Request::Complete { text, cursor })
}

pub(super) fn decode_hello_request(body: &[u8]) -> Result<Request<'_>, Error> {
    let invalid = |message: &'static str| Error::new(ErrorCode::ProtocolError, message);
    let (protocol, body) = body
        .split_first_chunk::<4>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let protocol = u32::from_be_bytes(*protocol);
    if protocol < MIN_PROTOCOL_VERSION {
        return Ok(Request::Hello {
            protocol,
            min_protocol: protocol,
            capabilities: WireCapabilities::EMPTY,
            flags: 0,
            client_version: "",
            client_name: "",
            os_user: "",
            client_hostname: "",
            client_agent: "",
            client_revision: 0,
            user: "",
            password: "",
            database: "",
        });
    }
    let (&flags, body) = body
        .split_first()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (length, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (version, body) = body
        .split_at_checked(u16::from_be_bytes(*length) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;
    let client_version =
        std::str::from_utf8(version).map_err(|_| invalid("invalid hello request"))?;
    let (length, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (name, body) = body
        .split_at_checked(u16::from_be_bytes(*length) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;
    let client_name = std::str::from_utf8(name).map_err(|_| invalid("invalid hello request"))?;
    let (os_user_len, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (hostname_len, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (agent_len, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (revision, body) = body
        .split_first_chunk::<8>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (os_user, body) = body
        .split_at_checked(u16::from_be_bytes(*os_user_len) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (hostname, body) = body
        .split_at_checked(u16::from_be_bytes(*hostname_len) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (agent, body) = body
        .split_at_checked(u16::from_be_bytes(*agent_len) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (user_len, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (user, body) = body
        .split_at_checked(u16::from_be_bytes(*user_len) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (password_len, body) = body
        .split_first_chunk::<2>()
        .ok_or_else(|| invalid("invalid hello request"))?;
    let (password, rest) = body
        .split_at_checked(u16::from_be_bytes(*password_len) as usize)
        .ok_or_else(|| invalid("invalid hello request"))?;

    let (database, min_protocol, capabilities) = if protocol >= 24 {
        let parsed_v24 = (|| -> Option<(&[u8], u32, WireCapabilities)> {
            let (db_len, rest) = rest.split_first_chunk::<2>()?;
            let (database, rest) = rest.split_at_checked(u16::from_be_bytes(*db_len) as usize)?;
            let (min_proto_bytes, rest) = rest.split_first_chunk::<4>()?;
            let min_protocol = u32::from_be_bytes(*min_proto_bytes);
            let (cap_bytes, rest) = rest.split_first_chunk::<8>()?;
            let capabilities = WireCapabilities::from_bits(u64::from_be_bytes(*cap_bytes));
            let (ext_count_bytes, mut tail) = rest.split_first_chunk::<2>()?;
            for _ in 0..u16::from_be_bytes(*ext_count_bytes) {
                let _k = read_short_str(&mut tail)?;
                let _v = read_short_str(&mut tail)?;
            }
            Some((database, min_protocol, capabilities))
        })();
        match parsed_v24 {
            Some(decoded) => decoded,
            None if protocol > PROTOCOL_VERSION => (&[][..], protocol, WireCapabilities::EMPTY),
            None => return Err(invalid("invalid hello request")),
        }
    } else {
        (
            rest,
            protocol,
            WireCapabilities::default_for_protocol(protocol),
        )
    };

    Ok(Request::Hello {
        protocol,
        min_protocol,
        capabilities,
        flags,
        client_version,
        client_name,
        os_user: std::str::from_utf8(os_user).map_err(|_| invalid("invalid hello request"))?,
        client_hostname: std::str::from_utf8(hostname)
            .map_err(|_| invalid("invalid hello request"))?,
        client_agent: std::str::from_utf8(agent).map_err(|_| invalid("invalid hello request"))?,
        client_revision: u64::from_be_bytes(*revision),
        user: std::str::from_utf8(user).map_err(|_| invalid("invalid hello request"))?,
        password: std::str::from_utf8(password).map_err(|_| invalid("invalid hello request"))?,
        database: std::str::from_utf8(database).map_err(|_| invalid("invalid hello request"))?,
    })
}
