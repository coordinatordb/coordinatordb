use super::conn::NativeNodeConn;
use super::pool::NodePool;
use super::streams::read_next_stream_block;
use crate::protocol::{
    Request, STATUS_ERROR, decode_request, error_response_with_limit, read_frame_with_limit_async,
    result_response_with_limit, write_frame_with_limit_async,
};
use crate::tls::AsyncClientStream;
use coordinator::{DataType, Error, ErrorCode, QueryResult};
use coordinator_cluster::{NodeAuth, NodeEndpoint};
use coordinator_columns::BlockSchema;
use std::sync::Arc;
use std::time::Duration;

async fn loopback_conn_pair(current_db: &str) -> (NativeNodeConn, tokio::net::TcpStream) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (client_res, server_res) =
        tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
    let client = client_res.unwrap();
    let (server, _) = server_res.unwrap();
    let conn = NativeNodeConn {
        stream: AsyncClientStream::Plain(client),
        max_message_size: crate::protocol::MAX_FRAME,
        current_db: current_db.to_owned(),
        last_transport_broken: false,
        last_stale_retryable: false,
        last_write_failed: false,
    };
    (conn, server)
}

#[test]
fn node_pool_clear_database_matches_exact_case() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let pool = NodePool::new();
        let (conn_lower, _srv_lower) = loopback_conn_pair("app").await;
        let (conn_upper, _srv_upper) = loopback_conn_pair("App").await;
        pool.checkin(conn_lower);
        pool.checkin(conn_upper);

        pool.clear_database("app");

        let remaining = pool.checkout().expect("case-distinct DB must stay pooled");
        assert_eq!(remaining.current_db, "App");
        assert!(pool.checkout().is_none());
    });
}

#[test]
fn ensure_database_switches_for_case_distinct_names() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (mut conn, mut server) = loopback_conn_pair("app").await;
        let endpoint = NodeEndpoint {
            id: "shard-1".to_owned(),
            address: "127.0.0.1:1".to_owned(),
            auth: NodeAuth::Anonymous,
            timeout_ms: 2_000,
            weight: 100,
            max_disk_usage_percent: 90,
            tls: Default::default(),
        };
        let peer = tokio::spawn(async move {
            let frame = read_frame_with_limit_async(&mut server, crate::protocol::MAX_FRAME)
                .await
                .unwrap()
                .expect("expected USE frame");
            let req = decode_request(&frame).unwrap();
            let Request::Query(sql) = req else {
                panic!("expected USE query, got {req:?}");
            };
            assert_eq!(sql, "USE App");
            let ok = result_response_with_limit(
                &QueryResult {
                    columns: Vec::new(),
                    types: Vec::new(),
                    rows: Vec::new(),
                },
                crate::protocol::MAX_FRAME,
            )
            .unwrap();
            write_frame_with_limit_async(&mut server, &ok, crate::protocol::MAX_FRAME)
                .await
                .unwrap();
        });

        conn.ensure_database_async("App", &endpoint).await.unwrap();
        assert_eq!(conn.current_db, "App");
        peer.await.unwrap();
    });
}

#[test]
fn malformed_stream_error_marks_connection_non_reusable() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64]));
        let types = vec![DataType::UInt64];

        // Well-formed STATUS_ERROR keeps the connection reusable.
        let (mut conn_ok, mut server_ok) = loopback_conn_pair("default").await;
        let valid_err = error_response_with_limit(
            &Error::new(ErrorCode::UnknownTable, "Unknown table t"),
            crate::protocol::MAX_FRAME,
        );
        write_frame_with_limit_async(&mut server_ok, &valid_err, crate::protocol::MAX_FRAME)
            .await
            .unwrap();
        let (err, reusable) = read_next_stream_block(
            &mut conn_ok,
            &schema,
            &types,
            Duration::from_secs(2),
            "peer",
        )
        .await
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownTable);
        assert!(reusable);

        // Truncated STATUS_ERROR must not return the socket to the pool.
        let (mut conn_bad, mut server_bad) = loopback_conn_pair("default").await;
        write_frame_with_limit_async(
            &mut server_bad,
            &[STATUS_ERROR, 0x01],
            crate::protocol::MAX_FRAME,
        )
        .await
        .unwrap();
        let (err, reusable) = read_next_stream_block(
            &mut conn_bad,
            &schema,
            &types,
            Duration::from_secs(2),
            "peer",
        )
        .await
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::ProtocolError);
        assert!(!reusable);
    });
}
