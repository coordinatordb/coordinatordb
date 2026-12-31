use super::admission::{AuthFailureCounts, Counter, ServerAuthCounters};
use super::connection::{NodeAllowAllAccess, ScopedShardIdentity, is_authorized_inter_node};
use super::lifecycle::{
    addresses_collide, bind_prometheus, exposed_without_tls_warning, format_memory_budget,
    format_storage_disks, low_disk_space_warning, low_open_file_limit_warning,
};
use crate::config;
use crate::protocol::binary_size;
use coordinator::{Connection, ErrorCode};
use std::net::SocketAddr;
use std::sync::Arc;

#[test]
fn binary_size_picks_the_largest_unit_with_two_decimals() {
    assert_eq!(binary_size(0), "0.00 B");
    assert_eq!(binary_size(1023), "1023.00 B");
    assert_eq!(binary_size(1024), "1.00 KiB");
    assert_eq!(binary_size(1536), "1.50 KiB");
    assert_eq!(binary_size(7_449_411_584), "6.94 GiB");
    assert_eq!(binary_size(17_179_869_184), "16.00 GiB");
    // EiB is the last unit: the largest size stays in it.
    assert_eq!(binary_size(u64::MAX), "16.00 EiB");
}

#[test]
fn format_memory_budget_formats_unlimited_and_explicit_limits() {
    assert_eq!(
        format_memory_budget(0, 64 * 1024 * 1024, 0),
        "Memory limit: unlimited (part cache: 64.00 MiB, uncompressed cache: off)"
    );
    assert_eq!(
        format_memory_budget(12 * 1024 * 1024 * 1024, 0, 1024 * 1024 * 1024),
        "Memory limit: 12.00 GiB (part cache: off, uncompressed cache: 1.00 GiB)"
    );
}

#[test]
fn startup_warnings_fire_only_below_thresholds() {
    let gib = 1024 * 1024 * 1024;
    assert_eq!(low_disk_space_warning(0, 0), None);
    assert_eq!(low_disk_space_warning(50 * gib, 100 * gib), None);
    assert_eq!(
        low_disk_space_warning(5 * gib, 100 * gib).as_deref(),
        Some("Low disk space: only 5.00 GiB (5.0%) free")
    );
    assert_eq!(
        low_disk_space_warning(512 * 1024 * 1024, 2 * gib).as_deref(),
        Some("Low disk space: only 512.00 MiB (25.0%) free")
    );

    assert_eq!(low_open_file_limit_warning(None), None);
    assert_eq!(low_open_file_limit_warning(Some(4096)), None);
    assert_eq!(
        low_open_file_limit_warning(Some(256)).as_deref(),
        Some("Low open-file limit (ulimit -n = 256); recommended >= 65536")
    );

    let loopback_v4: SocketAddr = "127.0.0.1:24700".parse().unwrap();
    let loopback_v6: SocketAddr = "[::1]:24700".parse().unwrap();
    let exposed_v4: SocketAddr = "0.0.0.0:24700".parse().unwrap();
    let exposed_v6: SocketAddr = "[::]:24700".parse().unwrap();
    assert_eq!(exposed_without_tls_warning(loopback_v4, false), None);
    assert_eq!(exposed_without_tls_warning(loopback_v6, false), None);
    assert_eq!(exposed_without_tls_warning(exposed_v4, true), None);
    assert_eq!(
        exposed_without_tls_warning(exposed_v4, false).as_deref(),
        Some("Native listener 0.0.0.0:24700 is exposed on a non-loopback address without TLS.")
    );
    assert_eq!(
        exposed_without_tls_warning(exposed_v6, false).as_deref(),
        Some("Native listener [::]:24700 is exposed on a non-loopback address without TLS.")
    );
}

#[test]
fn format_storage_disks_reports_only_multi_disk_setups() {
    let mut storage = coordinator_files::StorageConfig::default();
    assert_eq!(format_storage_disks(&storage), None);

    storage
        .disks
        .push(coordinator_files::DiskConfig::local("nvme_2", "/mnt/nvme2"));
    storage.disks.push(coordinator_files::DiskConfig::s3(
        "archive_s3",
        coordinator_files::S3DiskConfig::default(),
    ));
    storage.disks.push(coordinator_files::DiskConfig::r2(
        "cold_r2",
        coordinator_files::R2DiskConfig::default(),
    ));
    assert_eq!(
        format_storage_disks(&storage).as_deref(),
        Some(
            "Storage disks: 4 configured (default [Local], nvme_2 [Local], archive_s3 [S3], cold_r2 [R2])"
        )
    );
}

#[test]
fn addresses_collide_detects_exact_and_wildcard_overlaps() {
    let lo4: SocketAddr = "127.0.0.1:24702".parse().unwrap();
    let any4: SocketAddr = "0.0.0.0:24702".parse().unwrap();
    let other4: SocketAddr = "127.0.0.2:24702".parse().unwrap();
    let diff_port: SocketAddr = "127.0.0.1:24703".parse().unwrap();
    let lo6: SocketAddr = "[::1]:24702".parse().unwrap();
    let any6: SocketAddr = "[::]:24702".parse().unwrap();

    assert!(addresses_collide(lo4, lo4));
    assert!(addresses_collide(lo4, any4));
    assert!(addresses_collide(any4, lo4));
    assert!(addresses_collide(lo6, any6));
    assert!(!addresses_collide(lo4, other4));
    assert!(!addresses_collide(lo4, diff_port));
    assert!(!addresses_collide(lo4, lo6));
    assert!(!addresses_collide(any4, any6));
}

#[test]
fn bind_prometheus_rejects_collisions_and_skips_when_disabled() {
    let native_addr: SocketAddr = "127.0.0.1:24700".parse().unwrap();
    let http_addr: SocketAddr = "127.0.0.1:24702".parse().unwrap();

    let disabled = config::PrometheusConfig::default();
    assert!(
        bind_prometheus(&disabled, Some(http_addr), native_addr)
            .unwrap()
            .is_none()
    );

    let collide_http = config::PrometheusConfig {
        enabled: true,
        host: "0.0.0.0".into(),
        port: 24702,
        ..config::PrometheusConfig::default()
    };
    let err = bind_prometheus(&collide_http, Some(http_addr), native_addr).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
    assert!(err.message().contains("HTTP listener"), "{err}");

    let collide_native = config::PrometheusConfig {
        enabled: true,
        host: "127.0.0.1".into(),
        port: 24700,
        ..config::PrometheusConfig::default()
    };
    let err = bind_prometheus(&collide_native, Some(http_addr), native_addr).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ConfigurationError);
    assert!(err.message().contains("native listener"), "{err}");

    let ephemeral = config::PrometheusConfig {
        enabled: true,
        host: "127.0.0.1".into(),
        port: 0,
        ..config::PrometheusConfig::default()
    };
    let (_listener, bound) = bind_prometheus(&ephemeral, Some(http_addr), native_addr)
        .unwrap()
        .expect("ephemeral Prometheus listener should bind");
    assert_ne!(bound.port(), 0);
}

#[test]
fn admission_counters_track_active_and_rejections() {
    let unlimited = Counter::new_queries(0);
    assert_eq!(unlimited.active(), 0);
    let p1 = unlimited.acquire().unwrap();
    let p2 = unlimited.acquire().unwrap();
    assert_eq!(unlimited.active(), 2);
    drop(p1);
    assert_eq!(unlimited.active(), 1);
    drop(p2);
    assert_eq!(unlimited.active(), 0);
    assert_eq!(unlimited.rejected(), 0);

    let bounded_queries = Counter::new_queries(1);
    let q1 = bounded_queries.acquire().unwrap();
    assert!(bounded_queries.acquire().is_none());
    assert_eq!(bounded_queries.rejected(), 1);
    drop(q1);

    let bounded_conns = Counter::new_connections(1);
    let c1 = bounded_conns.acquire().unwrap();
    assert!(bounded_conns.acquire().is_none());
    // Connections do not auto-increment on acquire() so Raft bypasses are not miscounted.
    assert_eq!(bounded_conns.rejected(), 0);
    bounded_conns.record_rejection();
    assert_eq!(bounded_conns.rejected(), 1);
    drop(c1);

    let auth = ServerAuthCounters::default();
    auth.record_native_failure();
    auth.record_http_failure();
    auth.record_http_failure();
    auth.record_node_failure();
    auth.record_prometheus_failure();
    assert_eq!(
        auth.snapshot(),
        AuthFailureCounts {
            native: 1,
            http: 2,
            node: 1,
            prometheus: 1,
        }
    );
}

#[test]
fn inter_node_authorization_accepts_secret_anonymous_and_active_admin_only() {
    let mut db = Connection::open_in_memory().unwrap();
    let access = db
        .access_store()
        .expect("in-memory connection exposes an AccessStore");

    // Anonymous mode: any local_only inter-node session is authorized; non-local_only is not.
    assert!(access.is_anonymous_mode());
    assert!(is_authorized_inter_node(true, false, "default", &access));
    assert!(is_authorized_inter_node(
        true,
        true,
        crate::cluster_transport::NODE_AUTH_USER,
        &access
    ));
    assert!(!is_authorized_inter_node(false, false, "default", &access));

    // Enforced RBAC mode: secret sessions and active ADMIN accounts are authorized;
    // regular users, non-local_only sessions, and demoted/dropped admins are denied.
    db.execute("CREATE USER cluster_admin WITH PASSWORD 'pw' ADMIN")
        .unwrap();
    db.set_user("cluster_admin");
    db.execute("CREATE USER alice WITH PASSWORD 'pw'").unwrap();
    assert!(!access.is_anonymous_mode());
    assert!(is_authorized_inter_node(
        true,
        true,
        crate::cluster_transport::NODE_AUTH_USER,
        &access
    ));
    assert!(is_authorized_inter_node(
        true,
        false,
        "cluster_admin",
        &access
    ));
    assert!(!is_authorized_inter_node(
        false,
        false,
        "cluster_admin",
        &access
    ));
    assert!(!is_authorized_inter_node(true, false, "alice", &access));
    assert!(!is_authorized_inter_node(true, false, "default", &access));

    // Revoking ADMIN immediately revokes inter-node authorization on existing pooled sessions.
    db.execute("CREATE USER root_admin WITH PASSWORD 'pw' ADMIN")
        .unwrap();
    db.execute("ALTER USER cluster_admin NOADMIN").unwrap();
    assert!(!is_authorized_inter_node(
        true,
        false,
        "cluster_admin",
        &access
    ));
    assert!(is_authorized_inter_node(true, false, "root_admin", &access));
}

#[test]
fn scoped_shard_identity_enforces_rls_for_admin_sessions_and_restores_original_policy() {
    let mut db = Connection::open_in_memory().unwrap();
    let access = db
        .access_store()
        .expect("in-memory connection exposes an AccessStore");
    db.execute("CREATE USER cluster_admin WITH PASSWORD 'pw' ADMIN")
        .unwrap();
    db.set_user("cluster_admin");
    db.execute("CREATE USER alice WITH PASSWORD 'pw'").unwrap();
    db.execute("CREATE TABLE items (id UInt64, owner String) ENGINE = MemoryStore")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 'alice'), (2, 'bob')")
        .unwrap();
    db.execute("GRANT SELECT ON default.items TO alice")
        .unwrap();
    db.execute(
        "CREATE ROW POLICY alice_only ON default.items FOR SELECT USING owner = 'alice' TO alice",
    )
    .unwrap();

    let alice_id = coordinator::ExecutionIdentity {
        user: "alice".to_owned(),
        active_roles: coordinator::ActiveRoleSet::All,
        access_version: access.sql_version(),
    };

    // 1. Admin-authenticated inter-node session (NodeAuth::UserPassword, authenticated_as_node = false):
    //    must switch to alice's RLS context and restore AccessStore + cluster_admin on drop
    //    (never escalating the session to NodeAllowAllAccess / __node__).
    db.set_select_access(Arc::clone(&access) as Arc<dyn coordinator::SelectAccess>);
    db.set_user("cluster_admin");
    {
        let scoped =
            ScopedShardIdentity::enter(&mut db, Some(&alice_id), true, false, &access, None);
        assert_eq!(scoped.db.current_user(), "alice");
        let res = scoped.db.query("SELECT id FROM items ORDER BY id").unwrap();
        assert_eq!(res.rows.len(), 1);
        assert_eq!(res.rows[0][0], coordinator::Value::UInt64(1));
    }
    assert_eq!(db.current_user(), "cluster_admin");
    // Verify restored policy is the live AccessStore (demoting cluster_admin denies SELECT,
    // whereas restoring NodeAllowAllAccess would have allowed it unconditionally).
    db.execute("CREATE USER backup_admin WITH PASSWORD 'pw' ADMIN")
        .unwrap();
    db.execute("ALTER USER cluster_admin NOADMIN").unwrap();
    let err = db.query("SELECT id FROM items").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::AccessDenied);

    // 2. Secret-authenticated node session (restore_node_allow_all = true):
    //    switches to alice during the query and restores NodeAllowAllAccess + __node__ on drop.
    db.set_select_access(Arc::new(NodeAllowAllAccess));
    db.set_user(crate::cluster_transport::NODE_AUTH_USER);
    {
        let scoped =
            ScopedShardIdentity::enter(&mut db, Some(&alice_id), true, true, &access, None);
        let res = scoped.db.query("SELECT id FROM items ORDER BY id").unwrap();
        assert_eq!(res.rows.len(), 1);
    }
    assert_eq!(db.current_user(), crate::cluster_transport::NODE_AUTH_USER);
    let all = db.query("SELECT id FROM items ORDER BY id").unwrap();
    assert_eq!(all.rows.len(), 2);

    // 3. Unauthorized session (allow_identity_switch = false): identity is ignored.
    db.set_select_access(Arc::clone(&access) as Arc<dyn coordinator::SelectAccess>);
    db.set_user("alice");
    {
        let admin_id = coordinator::ExecutionIdentity {
            user: "backup_admin".to_owned(),
            active_roles: coordinator::ActiveRoleSet::All,
            access_version: access.sql_version(),
        };
        let scoped =
            ScopedShardIdentity::enter(&mut db, Some(&admin_id), false, false, &access, None);
        assert_eq!(scoped.db.current_user(), "alice");
        let res = scoped.db.query("SELECT id FROM items ORDER BY id").unwrap();
        assert_eq!(res.rows.len(), 1);
    }
}
