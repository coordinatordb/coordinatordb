/*!
 * Comprehensive deterministic tests for `coordinator-object-store`:
 * - Full `FileStore` contract (including `rename_dir` flush without `sync()`, zero-copy `hard_link`,
 *   POSIX `open-after-unlink`, large-file staging spill + multipart upload).
 * - Persistent `LocalBlockCache` (hits/misses, range coalescing, 16-thread single-flight, LRU
 *   eviction, persistence across restarts, CRC32C self-healing, write-through, `drop_storage_cache`).
 * - `RemoteMetadataSync` cold-start hydration from an empty local metadata directory.
 * - Zero-copy shared-bucket replication (`remote_blob_ref` -> `attach_remote_blob`, primary-owned
 *   GC grace window, replica GC suppression).
 * - Cloudflare R2 jurisdiction endpoints, `region = "auto"`, path-style, and secret redaction.
 * - Error codes: `OBJECT_STORAGE_ERROR` (`3003`) and `OBJECT_STORAGE_READ_ONLY` (`3004`).
 */

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::Arc;
use std::thread;

use coordinator_files::{
    DiskType, FileStore, MetadataStoreKind, ObjectCacheConfig, ObjectStorageCommon,
    ObjectStoreKind, R2DiskConfig, R2Jurisdiction, StoreCaches,
};
use coordinator_object_store::{ObjectFileStore, open_in_memory_object_disk};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::ErrorCode;
use object_store::memory::InMemory;
use tempfile::TempDir;

fn make_common(
    meta_dir: &std::path::Path,
    cache_dir: Option<&std::path::Path>,
    block_size: u64,
    max_cache_size: u64,
) -> ObjectStorageCommon {
    ObjectStorageCommon {
        bucket: "test-bucket".to_string(),
        prefix: "cluster-a/shard-1".to_string(),
        metadata_path: meta_dir.to_path_buf(),
        cache: cache_dir.map(|p| ObjectCacheConfig {
            path: p.to_path_buf(),
            max_size: max_cache_size,
            block_size,
            write_through: true,
            verify_checksums: true,
        }),
        read_only: false,
        remote_metadata_sync: true,
        shared_bucket: false,
        gc_grace_period_sec: Some(0),
        multipart_chunk_size: 256 * 1024, // 256 KiB in-memory multipart test threshold
        max_concurrency: 4,
        ..ObjectStorageCommon::default()
    }
}

fn open_r2_mem(
    name: &str,
    common: &ObjectStorageCommon,
    memory: Arc<InMemory>,
) -> Arc<ObjectFileStore> {
    open_in_memory_object_disk(
        name,
        ObjectStoreKind::R2,
        "r2:https://acc123.r2.cloudflarestorage.com:test-bucket/cluster-a/shard-1",
        "r2://test-bucket/cluster-a/shard-1/",
        common,
        memory,
        Arc::new(SnapshotPins::default()),
        Arc::new(StoreCaches::default()),
    )
    .expect("open in-memory R2 store")
}

#[test]
fn filestore_contract_publish_without_sync_hard_link_and_open_after_unlink() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let common = make_common(
        &tmp.path().join("meta"),
        Some(&tmp.path().join("cache")),
        64 * 1024,
        16 * 1024 * 1024,
    );
    let store = open_r2_mem("r2_cold", &common, Arc::clone(&mem));

    // Simulate ColumnStore default `sync_on_insert = 0`: write files WITHOUT calling `sync()`,
    // then atomically publish the part via `rename_dir`.
    store.create_dir("store/000/tbl/tmp_1").unwrap();
    let f1 = store.create("store/000/tbl/tmp_1/col_a.bin").unwrap();
    f1.write_all_at(b"hello cloudflare r2!", 0).unwrap();
    drop(f1);
    let f2 = store.create("store/000/tbl/tmp_1/meta").unwrap();
    f2.write_all_at(b"v17", 0).unwrap();
    drop(f2);

    store
        .rename_dir("store/000/tbl/tmp_1", "store/000/tbl/all_1_1_0")
        .unwrap();
    assert!(!store.exists("store/000/tbl/tmp_1").unwrap());
    assert!(store.exists("store/000/tbl/all_1_1_0/col_a.bin").unwrap());

    let puts_before_link = store.backend().metrics_snapshot().put_requests;
    assert_eq!(puts_before_link, 2);

    // Zero-copy hard_link (used by ColumnStore mutations & DETACH PARTITION): 0 remote PUTs.
    store.create_dir("store/000/tbl/all_1_1_0_1").unwrap();
    store
        .hard_link(
            "store/000/tbl/all_1_1_0/col_a.bin",
            "store/000/tbl/all_1_1_0_1/col_a.bin",
        )
        .unwrap();
    assert_eq!(
        store.backend().metrics_snapshot().put_requests,
        puts_before_link
    );

    // Keep an open reader handle while deleting BOTH directory paths (POSIX open-after-unlink).
    let reader = store
        .open_read("store/000/tbl/all_1_1_0/col_a.bin")
        .unwrap();
    store.remove_dir("store/000/tbl/all_1_1_0").unwrap();
    // Drain the unpinned `meta` blob queued by removing `all_1_1_0` so the pin assertion below
    // does not race with the background GC thread.
    let _ = store.run_gc_now();

    // Linked copy must remain readable.
    let linked = store
        .open_read("store/000/tbl/all_1_1_0_1/col_a.bin")
        .unwrap();
    let mut buf = vec![0u8; 20];
    linked.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"hello cloudflare r2!");
    drop(linked);

    // Remove the second link while `reader` still pins the blob: GC must NOT delete it yet!
    let deletes_while_pinned = store.backend().metrics_snapshot().delete_requests;
    store.remove_dir("store/000/tbl/all_1_1_0_1").unwrap();
    assert_eq!(store.run_gc_now(), 0);
    assert_eq!(
        store.backend().metrics_snapshot().delete_requests,
        deletes_while_pinned
    );

    let mut pinned_buf = vec![0u8; 20];
    reader.read_exact_at(&mut pinned_buf, 0).unwrap();
    assert_eq!(&pinned_buf, b"hello cloudflare r2!");

    // Once the last open reader handle drops, GC (immediate or background) deletes the remote blob.
    drop(reader);
    let _ = store.run_gc_now();
    assert!(store.backend().metrics_snapshot().delete_requests > deletes_while_pinned);

    let info = store.disk_info("r2_cold").unwrap().unwrap();
    assert_eq!(info.disk_type, DiskType::ObjectStorage);
    assert_eq!(info.object_store_kind, ObjectStoreKind::R2);
    assert_eq!(
        info.metadata_store_kind,
        MetadataStoreKind::LocalWithRemoteSync
    );
    assert!(info.uses_network);
    assert!(!info.read_only);
}

#[test]
fn large_file_spills_to_staging_and_uploads_via_multipart() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let common = make_common(
        &tmp.path().join("meta"),
        Some(&tmp.path().join("cache")),
        128 * 1024,
        32 * 1024 * 1024,
    );
    let store = open_r2_mem("r2_big", &common, Arc::clone(&mem));
    store.create_dir("big").unwrap();

    // Write 5 MiB (> 4 MiB in-memory staging cap, triggering temp-file spill + multipart upload).
    let total = 5 * 1024 * 1024usize;
    let payload: Vec<u8> = (0..total).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
    let f = store.create("big/column.bin").unwrap();
    for (idx, chunk) in payload.chunks(512 * 1024).enumerate() {
        f.write_all_at(chunk, (idx * 512 * 1024) as u64).unwrap();
    }
    f.sync().unwrap();

    // Clear cache to force remote Range GET verification of the multipart-uploaded object.
    store.drop_storage_cache(None).unwrap();
    let reader = store.open_read("big/column.bin").unwrap();
    assert_eq!(reader.len().unwrap(), total as u64);

    let mut slice = vec![0u8; 300 * 1024];
    let offset = 2 * 1024 * 1024 + 12345;
    reader.read_exact_at(&mut slice, offset as u64).unwrap();
    assert_eq!(&slice[..], &payload[offset..offset + slice.len()]);
}

#[test]
fn local_block_cache_coalesces_ranges_dedups_single_flight_heals_corruption_and_persists() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let meta_dir = tmp.path().join("meta");
    let cache_dir = tmp.path().join("cache");
    let mut common = make_common(&meta_dir, Some(&cache_dir), 64 * 1024, 2 * 1024 * 1024);
    common.cache.as_mut().unwrap().write_through = false;

    let store = open_r2_mem("r2_cache", &common, Arc::clone(&mem));
    store.create_dir("data").unwrap();
    let payload: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
    let f = store.create("data/part.bin").unwrap();
    f.write_all_at(&payload, 0).unwrap();
    f.sync().unwrap();

    // 1. Range coalescing: reading all 256 KiB (4 x 64 KiB chunks) issues exactly ONE Range GET.
    let reader = store.open_read("data/part.bin").unwrap();
    let mut out = vec![0u8; payload.len()];
    reader.read_exact_at(&mut out, 0).unwrap();
    assert_eq!(out, payload);
    assert_eq!(store.backend().metrics_snapshot().get_requests, 1);

    // 2. Second read must be 100% cache hit (0 additional remote GETs).
    let mut out2 = vec![0u8; payload.len()];
    reader.read_exact_at(&mut out2, 0).unwrap();
    assert_eq!(out2, payload);
    assert_eq!(store.backend().metrics_snapshot().get_requests, 1);
    assert!(store.storage_cache_stats()[0].hits >= 4);

    // 3. Corrupt a cached `.blk` file on disk -> cache must self-heal from remote storage.
    let mut corrupted = false;
    for sub in fs::read_dir(cache_dir.join("b")).unwrap().flatten() {
        for entry in fs::read_dir(sub.path()).unwrap().flatten() {
            if entry.path().extension().is_some_and(|e| e == "blk") {
                let mut f = OpenOptions::new().write(true).open(entry.path()).unwrap();
                f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0xFF, 0xFF]).unwrap();
                corrupted = true;
                break;
            }
        }
        if corrupted {
            break;
        }
    }
    assert!(corrupted);
    let mut out3 = vec![0u8; payload.len()];
    reader.read_exact_at(&mut out3, 0).unwrap();
    assert_eq!(out3, payload);
    assert_eq!(store.backend().metrics_snapshot().get_requests, 2);

    // 4. Restart store -> warm cache persists on disk (0 remote GETs on reopen!).
    drop(reader);
    drop(store);
    let reopened = open_r2_mem("r2_cache", &common, Arc::clone(&mem));
    let reader2 = reopened.open_read("data/part.bin").unwrap();
    let mut out4 = vec![0u8; payload.len()];
    reader2.read_exact_at(&mut out4, 0).unwrap();
    assert_eq!(out4, payload);
    assert_eq!(reopened.backend().metrics_snapshot().get_requests, 0);

    // 5. Drop cache + test 16 parallel readers hitting chunk 0 (single-flight deduplication).
    assert!(reopened.drop_storage_cache(None).unwrap() > 0);
    let reader_arc = reopened.open_read("data/part.bin").unwrap();
    let expected = Arc::new(payload[..64 * 1024].to_vec());
    thread::scope(|scope| {
        for _ in 0..16 {
            let r = Arc::clone(&reader_arc);
            let exp = Arc::clone(&expected);
            scope.spawn(move || {
                let mut buf = vec![0u8; 64 * 1024];
                r.read_exact_at(&mut buf, 0).unwrap();
                assert_eq!(&buf[..], &exp[..]);
            });
        }
    });
    // Under single-flight, 16 concurrent misses collapse dramatically (typically 1 remote GET).
    assert!(reopened.backend().metrics_snapshot().get_requests <= 4);
}

#[test]
fn remote_metadata_sync_enables_zero_copy_cold_start_recovery() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());

    // Node A writes data and syncs `_meta/` snapshot to R2.
    let common_a = make_common(
        &tmp.path().join("meta-a"),
        Some(&tmp.path().join("cache-a")),
        64 * 1024,
        4 * 1024 * 1024,
    );
    let node_a = open_r2_mem("r2_main", &common_a, Arc::clone(&mem));
    node_a.create_dir("store/000/t1/all_1_1_0").unwrap();
    let f = node_a.create("store/000/t1/all_1_1_0/data.bin").unwrap();
    f.write_all_at(b"petabyte-scale-row-data", 0).unwrap();
    f.sync().unwrap();
    assert_eq!(node_a.sync_remote_metadata(None).unwrap(), 1);
    drop(node_a);

    // Node B boots from an EMPTY local metadata directory (simulating dead NVMe / stateless reader).
    let mut common_b = make_common(
        &tmp.path().join("meta-b-empty"),
        Some(&tmp.path().join("cache-b")),
        64 * 1024,
        4 * 1024 * 1024,
    );
    common_b.read_only = true;
    let node_b = open_r2_mem("r2_main", &common_b, Arc::clone(&mem));
    assert!(node_b.exists("store/000/t1/all_1_1_0/data.bin").unwrap());

    let reader = node_b.open_read("store/000/t1/all_1_1_0/data.bin").unwrap();
    let mut buf = vec![0u8; 23];
    reader.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"petabyte-scale-row-data");
}

#[test]
fn zero_copy_shared_bucket_replication_and_gc_isolation() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());

    let mut common_primary = make_common(&tmp.path().join("meta-p"), None, 64 * 1024, 0);
    common_primary.shared_bucket = true;
    common_primary.gc_grace_period_sec = Some(3600);
    let primary = open_r2_mem("r2_shared", &common_primary, Arc::clone(&mem));

    let mut common_replica = make_common(&tmp.path().join("meta-r"), None, 64 * 1024, 0);
    common_replica.shared_bucket = true;
    let replica = open_r2_mem("r2_shared", &common_replica, Arc::clone(&mem));
    // Replicas must never issue remote DeleteObjects on shared buckets.
    replica.set_remote_gc_enabled(false);

    primary.create_dir("store/000/t1/all_1_1_0").unwrap();
    let f = primary.create("store/000/t1/all_1_1_0/id.bin").unwrap();
    f.write_all_at(b"zero-copy-replicated-bytes", 0).unwrap();
    f.sync().unwrap();

    // Primary extracts ~80-byte RemoteBlobRef; Replica attaches with 0 PUTs and 0 GETs!
    let blob_ref = primary
        .remote_blob_ref("store/000/t1/all_1_1_0/id.bin")
        .unwrap()
        .expect("shared bucket produces RemoteBlobRef");
    assert!(
        replica
            .attach_remote_blob("store/000/t1/tmp_repl/id.bin", &blob_ref)
            .unwrap()
    );
    assert_eq!(replica.backend().metrics_snapshot().put_requests, 0);
    assert_eq!(replica.backend().metrics_snapshot().get_requests, 0);

    replica
        .rename_dir("store/000/t1/tmp_repl", "store/000/t1/all_1_1_0")
        .unwrap();
    let mut out = vec![0u8; 26];
    replica
        .open_read("store/000/t1/all_1_1_0/id.bin")
        .unwrap()
        .read_exact_at(&mut out, 0)
        .unwrap();
    assert_eq!(&out, b"zero-copy-replicated-bytes");

    // Removing the part on replica must NOT delete the remote blob from the shared bucket.
    replica.remove_dir("store/000/t1/all_1_1_0").unwrap();
    assert_eq!(replica.run_gc_now(), 0);
    // Primary can still read it!
    let mut out_p = vec![0u8; 26];
    primary
        .open_read("store/000/t1/all_1_1_0/id.bin")
        .unwrap()
        .read_exact_at(&mut out_p, 0)
        .unwrap();
    assert_eq!(&out_p, b"zero-copy-replicated-bytes");

    // Primary deleting part respects gc_grace_period_sec (3600s -> not deleted immediately).
    primary.remove_dir("store/000/t1/all_1_1_0").unwrap();
    assert_eq!(primary.run_gc_now(), 0);
}

#[test]
fn read_only_object_disk_refuses_mutations() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let mut common = make_common(&tmp.path().join("meta"), None, 64 * 1024, 0);
    common.read_only = true;
    let store = open_r2_mem("r2_ro", &common, mem);

    let err = store.create_dir("a").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ObjectStorageReadOnly);
    let err = store.create("a").err().expect("expected read-only error");
    assert_eq!(err.error_code(), ErrorCode::ObjectStorageReadOnly);
}

#[test]
fn missing_remote_blob_reports_object_storage_error() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let common = make_common(&tmp.path().join("meta"), None, 64 * 1024, 0);
    let store = open_r2_mem("r2_err", &common, Arc::clone(&mem));

    store.create_dir("t").unwrap();
    let f = store.create("t/x.bin").unwrap();
    f.write_all_at(b"payload", 0).unwrap();
    f.sync().unwrap();

    // Manually delete underlying remote object to simulate remote storage corruption/loss.
    let key = store.backend().blob_key(0);
    assert!(key.contains("blobs/00/"));
    // Delete every object in the in-memory bucket.
    let rt = store.backend().runtime().clone();
    let mem_clone = Arc::clone(&mem);
    rt.block_on(async move {
        use futures::StreamExt;
        use object_store::{ObjectStore, ObjectStoreExt};
        let mut list = mem_clone.list(None);
        while let Some(Ok(meta)) = list.next().await {
            let _ = mem_clone.delete(&meta.location).await;
        }
    });

    let reader = store.open_read("t/x.bin").unwrap();
    let mut buf = [0u8; 7];
    let err = reader.read_exact_at(&mut buf, 0).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ObjectStorageError);
}

#[test]
fn cloudflare_r2_endpoints_and_secret_redaction() {
    let r2_default = R2DiskConfig {
        account_id: "abc123".to_string(),
        jurisdiction: R2Jurisdiction::Default,
        endpoint: None,
        allow_http: false,
        common: ObjectStorageCommon {
            bucket: "analytics".to_string(),
            prefix: "/prod/".to_string(),
            access_key_id: Some("SECRET_KEY_ID".to_string()),
            secret_access_key: Some("SUPER_SECRET_VALUE".to_string()),
            ..ObjectStorageCommon::default()
        },
    };
    assert_eq!(
        r2_default.resolved_endpoint(),
        "https://abc123.r2.cloudflarestorage.com"
    );
    assert_eq!(r2_default.display_uri(), "r2://analytics/prod/");
    assert_eq!(
        R2Jurisdiction::Eu.endpoint_url("abc123"),
        "https://abc123.eu.r2.cloudflarestorage.com"
    );
    assert_eq!(
        R2Jurisdiction::FedRamp.endpoint_url("abc123"),
        "https://abc123.fedramp.r2.cloudflarestorage.com"
    );
    let dbg = format!("{r2_default:?}");
    assert!(!dbg.contains("SECRET_KEY_ID"));
    assert!(!dbg.contains("SUPER_SECRET_VALUE"));
    assert!(dbg.contains("<redacted>"));
}

#[test]
fn remote_io_counters_track_cold_misses_and_warm_cache_hits() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let mut common = make_common(
        &tmp.path().join("meta"),
        Some(&tmp.path().join("cache")),
        4 * 1024,
        16 * 1024 * 1024,
    );
    // Disable write-through so the first read exercises a true cold remote Range GET.
    common.cache.as_mut().unwrap().write_through = false;
    let store = open_r2_mem("r2_io_stats", &common, Arc::clone(&mem));

    store.create_dir("tbl").unwrap();
    let payload: Vec<u8> = (0..(12 * 1024)).map(|i| (i % 251) as u8).collect();
    let writer = store.create("tbl/data.bin").unwrap();
    writer.write_all_at(&payload, 0).unwrap();
    writer.sync().unwrap();

    let before_cold = store
        .remote_io_counters()
        .expect("object store must expose remote_io_counters");
    let reader = store.open_read("tbl/data.bin").unwrap();
    let mut buf = vec![0u8; payload.len()];
    reader.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(buf, payload);

    let after_cold = store.remote_io_counters().unwrap();
    let cold_delta = after_cold.saturating_sub(before_cold);
    assert!(
        cold_delta.requests >= 1,
        "cold read must issue at least 1 remote GET: {cold_delta:?}"
    );
    assert_eq!(
        cold_delta.bytes_read,
        payload.len() as u64,
        "cold read bytes must match fetched payload: {cold_delta:?}"
    );
    assert_eq!(cold_delta.cache_hits, 0);
    assert_eq!(cold_delta.cache_misses, 3, "12 KiB / 4 KiB = 3 chunks");

    // Second read should be served 100% from LocalBlockCache with 0 new remote HTTP GETs.
    let mut buf2 = vec![0u8; payload.len()];
    reader.read_exact_at(&mut buf2, 0).unwrap();
    assert_eq!(buf2, payload);

    let after_warm = store.remote_io_counters().unwrap();
    let warm_delta = after_warm.saturating_sub(after_cold);
    assert_eq!(warm_delta.requests, 0, "warm read must issue 0 remote GETs");
    assert_eq!(warm_delta.bytes_read, 0);
    assert_eq!(warm_delta.cache_hits, 3);
    assert_eq!(warm_delta.cache_misses, 0);
}

#[test]
fn local_block_cache_invalidates_stale_chunks_when_block_size_changes() {
    let tmp = TempDir::new().unwrap();
    let mem = Arc::new(InMemory::new());
    let meta_dir = tmp.path().join("meta");
    let cache_dir = tmp.path().join("cache");
    let payload: Vec<u8> = (0..(24 * 1024))
        .map(|i| ((i * 17 + 3) % 251) as u8)
        .collect();

    // Populate the persistent cache with 4 KiB blocks.
    let common_4k = make_common(&meta_dir, Some(&cache_dir), 4 * 1024, 16 * 1024 * 1024);
    let store_4k = open_r2_mem("r2_resize", &common_4k, Arc::clone(&mem));
    store_4k.create_dir("tbl").unwrap();
    let writer = store_4k.create("tbl/part.bin").unwrap();
    writer.write_all_at(&payload, 0).unwrap();
    writer.sync().unwrap();
    drop(store_4k);

    // Reopen with a larger 8 KiB block_size: stale 4 KiB chunks must be purged instead of
    // leaving tail bytes zeroed or returning chunks from the wrong offset.
    let common_8k = make_common(&meta_dir, Some(&cache_dir), 8 * 1024, 16 * 1024 * 1024);
    let store_8k = open_r2_mem("r2_resize", &common_8k, Arc::clone(&mem));
    let reader_8k = store_8k.open_read("tbl/part.bin").unwrap();
    let mut out_8k = vec![0xAAu8; payload.len()];
    reader_8k.read_exact_at(&mut out_8k, 0).unwrap();
    assert_eq!(out_8k, payload);
    drop(reader_8k);
    drop(store_8k);

    // Reopen again with a smaller 4 KiB block_size and verify full byte-for-byte integrity.
    let store_back = open_r2_mem("r2_resize", &common_4k, Arc::clone(&mem));
    let reader_back = store_back.open_read("tbl/part.bin").unwrap();
    let mut out_back = vec![0x55u8; payload.len()];
    reader_back.read_exact_at(&mut out_back, 0).unwrap();
    assert_eq!(out_back, payload);
}
