/*!
 * Deterministic tests for self-contained local, server-side same-bucket `CopyObject`,
 * cross-bucket streaming, and incremental object-storage backups and restores.
 */

use std::fs;
use std::sync::Arc;

use coordinator_files::{FileStore, ObjectStorageCommon, ObjectStoreKind, StoreCaches};
use coordinator_object_store::{
    ObjectBackend, ObjectBackupStorageKind, ObjectBackupTarget, ObjectBaseBackup, ObjectFileStore,
    ObjectMetadataSnapshot, ObjectRestoreSource, RuntimeBridge, backup_object_disk,
    local_blob_path, open_in_memory_object_disk, prefixes_overlap_live_namespace,
    restore_object_disk,
};
use coordinator_snapshot::SnapshotPins;
use coordinator_types::ErrorCode;
use object_store::memory::InMemory;
use tempfile::TempDir;

fn make_common(meta_dir: &std::path::Path, prefix: &str) -> ObjectStorageCommon {
    ObjectStorageCommon {
        bucket: "prod-bucket".to_string(),
        prefix: prefix.to_string(),
        metadata_path: meta_dir.to_path_buf(),
        cache: None,
        read_only: false,
        remote_metadata_sync: true,
        shared_bucket: false,
        gc_grace_period_sec: Some(0),
        multipart_chunk_size: 128 * 1024,
        max_concurrency: 4,
        ..ObjectStorageCommon::default()
    }
}

fn make_backend(bucket_root: &str, prefix: &str, memory: Arc<InMemory>) -> Arc<ObjectBackend> {
    let trimmed = prefix.trim_matches('/');
    let identity = if trimmed.is_empty() {
        bucket_root.to_string()
    } else {
        format!("{bucket_root}/{trimmed}")
    };
    let runtime = Arc::new(RuntimeBridge::new_owned(2).expect("runtime"));
    Arc::new(ObjectBackend::from_in_memory(
        ObjectStoreKind::R2,
        identity,
        format!("r2://test/{trimmed}"),
        trimmed,
        memory,
        runtime,
        128 * 1024,
        4,
    ))
}

fn open_store(
    name: &str,
    bucket_root: &str,
    common: &ObjectStorageCommon,
    memory: Arc<InMemory>,
) -> Arc<ObjectFileStore> {
    let trimmed = common.normalized_prefix();
    let identity = if trimmed.is_empty() {
        bucket_root.to_string()
    } else {
        format!("{bucket_root}/{trimmed}")
    };
    open_in_memory_object_disk(
        name,
        ObjectStoreKind::R2,
        identity,
        format!("r2://test/{trimmed}"),
        common,
        memory,
        Arc::new(SnapshotPins::default()),
        Arc::new(StoreCaches::default()),
    )
    .expect("open in-memory object store")
}

fn write_part_file(store: &ObjectFileStore, dir: &str, file: &str, payload: &[u8]) {
    store.create_dir(dir).unwrap();
    let full = format!("{dir}/{file}");
    let handle = store.create(&full).unwrap();
    handle.write_all_at(payload, 0).unwrap();
    handle.sync().unwrap();
}

fn read_all(store: &ObjectFileStore, path: &str) -> Vec<u8> {
    let handle = store.open_read(path).unwrap();
    let len = handle.len().unwrap() as usize;
    let mut buf = vec![0u8; len];
    handle.read_exact_at(&mut buf, 0).unwrap();
    buf
}

#[test]
fn local_self_contained_backup_survives_live_gc_and_bucket_wipe() {
    let tmp = TempDir::new().unwrap();
    let prod_mem = Arc::new(InMemory::new());
    let prod_root = "r2:https://acct.r2.cloudflarestorage.com:prod-bucket";
    let live_meta = tmp.path().join("live_meta");
    let common = make_common(&live_meta, "cluster-a/shard-1");

    let small_payload = b"column-a-header-and-marks".to_vec();
    let large_payload: Vec<u8> = (0..(300 * 1024)).map(|i| (i % 251) as u8).collect();

    let live = open_store("r2_cold", prod_root, &common, Arc::clone(&prod_mem));
    write_part_file(&live, "db/t/part_1", "a.bin", &small_payload);
    write_part_file(&live, "db/t/part_1", "big.bin", &large_payload);
    live.create_dir("db/t/part_1_hl").unwrap();
    live.hard_link("db/t/part_1/a.bin", "db/t/part_1_hl/a.bin")
        .unwrap();
    live.checkpoint_metadata().unwrap();

    // Backup to local self-contained directory.
    let backup_disk_dir = tmp.path().join("backup_1/disks/r2_cold");
    let summary = backup_object_disk(
        &live_meta,
        live.backend(),
        true,
        &backup_disk_dir,
        ObjectBackupTarget::Local,
        None,
    )
    .unwrap();
    assert_eq!(summary.blob_storage, ObjectBackupStorageKind::Local);
    assert_eq!(summary.blob_count, 2); // hard-linked blob deduplicated
    assert_eq!(summary.copied_blobs, 2);
    assert_eq!(summary.reused_blobs, 0);

    let backed_snap =
        ObjectMetadataSnapshot::load_checkpoint_file(&backup_disk_dir.join("meta.ckpt")).unwrap();
    assert_eq!(backed_snap.gc_queue_len(), 0);
    for blob in backed_snap.blobs() {
        assert!(local_blob_path(&backup_disk_dir, blob.blob_id).is_file());
    }

    // Delete every file on live and run GC so every original remote blob is physically gone.
    // `remove_dir` wakes the background GC thread immediately, so blobs may be swept by either
    // the background worker or `run_gc_now()`.
    live.remove_dir("db/t/part_1").unwrap();
    live.remove_dir("db/t/part_1_hl").unwrap();
    let _ = live.run_gc_now();
    assert_eq!(live.run_gc_now(), 0);
    for blob in backed_snap.blobs() {
        assert!(live.backend().head(&blob.remote_key).unwrap().is_none());
    }
    drop(live);

    // Restore into a completely fresh bucket with a different prefix.
    let fresh_mem = Arc::new(InMemory::new());
    let fresh_root = "r2:https://acct.r2.cloudflarestorage.com:fresh-bucket";
    let restored_meta = tmp.path().join("restored_meta");
    let restored_common = make_common(&restored_meta, "dr/shard-1-restored");
    let target_backend = make_backend(fresh_root, "dr/shard-1-restored", Arc::clone(&fresh_mem));

    let restore_summary = restore_object_disk(
        &backup_disk_dir,
        &restored_meta,
        &target_backend,
        ObjectRestoreSource::Local,
    )
    .unwrap();
    assert_eq!(restore_summary.blob_count, 2);
    assert_eq!(restore_summary.restored_blobs, 2);
    assert_eq!(restore_summary.skipped_existing_blobs, 0);

    let restored_snap =
        ObjectMetadataSnapshot::load_checkpoint_file(&restored_meta.join("meta.ckpt")).unwrap();
    assert_eq!(restored_snap.gc_queue_len(), 0);
    for blob in restored_snap.blobs() {
        assert!(blob.remote_key.starts_with("dr/shard-1-restored/blobs/"));
    }

    let restored = open_store("r2_cold", fresh_root, &restored_common, fresh_mem);
    assert_eq!(read_all(&restored, "db/t/part_1/a.bin"), small_payload);
    assert_eq!(read_all(&restored, "db/t/part_1_hl/a.bin"), small_payload);
    assert_eq!(read_all(&restored, "db/t/part_1/big.bin"), large_payload);
}

#[test]
fn local_incremental_backup_hard_links_unchanged_blobs_and_stays_independent() {
    let tmp = TempDir::new().unwrap();
    let prod_mem = Arc::new(InMemory::new());
    let prod_root = "r2:https://acct.r2.cloudflarestorage.com:prod-bucket";
    let live_meta = tmp.path().join("live_meta");
    let common = make_common(&live_meta, "cluster-a/shard-1");

    let p1 = b"part-one-unchanged-bytes".to_vec();
    let p2 = b"part-two-freshly-inserted".to_vec();

    let live = open_store("r2_cold", prod_root, &common, Arc::clone(&prod_mem));
    write_part_file(&live, "db/t/p1", "col.bin", &p1);
    live.checkpoint_metadata().unwrap();

    let b1_dir = tmp.path().join("b1/disks/r2_cold");
    let s1 = backup_object_disk(
        &live_meta,
        live.backend(),
        true,
        &b1_dir,
        ObjectBackupTarget::Local,
        None,
    )
    .unwrap();
    assert_eq!(s1.copied_blobs, 1);
    assert_eq!(s1.reused_blobs, 0);

    // Insert a second part, then take incremental local backup B2 using a fresh backend handle
    // so we can assert exact download byte count.
    write_part_file(&live, "db/t/p2", "col.bin", &p2);
    live.checkpoint_metadata().unwrap();

    let b2_dir = tmp.path().join("b2/disks/r2_cold");
    let read_backend = make_backend(prod_root, "cluster-a/shard-1", Arc::clone(&prod_mem));
    let s2 = backup_object_disk(
        &live_meta,
        &read_backend,
        true,
        &b2_dir,
        ObjectBackupTarget::Local,
        Some(ObjectBaseBackup::Local { disk_dir: &b1_dir }),
    )
    .unwrap();
    assert_eq!(s2.blob_count, 2);
    assert_eq!(s2.reused_blobs, 1);
    assert_eq!(s2.copied_blobs, 1);
    assert_eq!(read_backend.metrics_snapshot().get_bytes, p2.len() as u64);

    // Delete B1 completely AND purge all live blobs via GC: B2 must remain 100% restorable.
    fs::remove_dir_all(&b1_dir).unwrap();
    let live_snap =
        ObjectMetadataSnapshot::load_checkpoint_file(&live_meta.join("meta.ckpt")).unwrap();
    assert_eq!(live_snap.blobs().len(), 2);
    live.remove_dir("db/t/p1").unwrap();
    live.remove_dir("db/t/p2").unwrap();
    let _ = live.run_gc_now();
    assert_eq!(live.run_gc_now(), 0);
    for blob in live_snap.blobs() {
        assert!(live.backend().head(&blob.remote_key).unwrap().is_none());
    }
    drop(live);

    let fresh_mem = Arc::new(InMemory::new());
    let restored_meta = tmp.path().join("restored_meta");
    let restored_common = make_common(&restored_meta, "restored");
    let target_backend = make_backend(prod_root, "restored", Arc::clone(&fresh_mem));

    restore_object_disk(
        &b2_dir,
        &restored_meta,
        &target_backend,
        ObjectRestoreSource::Local,
    )
    .unwrap();

    let restored = open_store("r2_cold", prod_root, &restored_common, fresh_mem);
    assert_eq!(read_all(&restored, "db/t/p1/col.bin"), p1);
    assert_eq!(read_all(&restored, "db/t/p2/col.bin"), p2);
}

#[test]
fn remote_native_copy_backup_and_restore_survive_live_gc_with_zero_host_download() {
    let tmp = TempDir::new().unwrap();
    let bucket_mem = Arc::new(InMemory::new());
    let bucket_root = "r2:https://acct.r2.cloudflarestorage.com:prod-bucket";
    let live_meta = tmp.path().join("live_meta");
    let common = make_common(&live_meta, "cluster-a/shard-1");

    let payload = vec![0xAB; 200 * 1024];
    let live = open_store("r2_cold", bucket_root, &common, Arc::clone(&bucket_mem));
    write_part_file(&live, "db/t/p1", "data.bin", &payload);
    live.checkpoint_metadata().unwrap();

    // Server-side CopyObject backup inside the same bucket.
    let src_backend = make_backend(bucket_root, "cluster-a/shard-1", Arc::clone(&bucket_mem));
    let backup_dir = tmp.path().join("b_remote/disks/r2_cold");
    let summary = backup_object_disk(
        &live_meta,
        &src_backend,
        true,
        &backup_dir,
        ObjectBackupTarget::Remote {
            target_backend: &src_backend,
            target_prefix: "backups/2026-12-19/r2_cold",
            target_connection: None,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        summary.blob_storage,
        ObjectBackupStorageKind::RemoteSameBucket
    );
    assert_eq!(summary.copied_blobs, 1);
    assert_eq!(summary.reused_blobs, 0);
    // Pure server-side CopyObject: zero bytes downloaded through the host!
    assert_eq!(src_backend.metrics_snapshot().get_bytes, 0);
    assert!(!backup_dir.join("blobs").exists());

    // Delete all live data and run GC.
    let live_snap =
        ObjectMetadataSnapshot::load_checkpoint_file(&live_meta.join("meta.ckpt")).unwrap();
    assert_eq!(live_snap.blobs().len(), 1);
    live.remove_dir("db/t/p1").unwrap();
    let _ = live.run_gc_now();
    assert_eq!(live.run_gc_now(), 0);
    for blob in live_snap.blobs() {
        assert!(live.backend().head(&blob.remote_key).unwrap().is_none());
    }
    drop(live);

    // Restore into a new isolated prefix in the same bucket via server-side CopyObject.
    let restored_meta = tmp.path().join("restored_meta");
    let restored_common = make_common(&restored_meta, "cluster-a/shard-1-restored");
    let target_backend = make_backend(
        bucket_root,
        "cluster-a/shard-1-restored",
        Arc::clone(&bucket_mem),
    );
    let restore_summary = restore_object_disk(
        &backup_dir,
        &restored_meta,
        &target_backend,
        ObjectRestoreSource::Remote {
            source_backend: &target_backend,
            backup_bucket_root: bucket_root,
        },
    )
    .unwrap();
    assert_eq!(restore_summary.restored_blobs, 1);
    assert_eq!(restore_summary.native_copied_blobs, 1);
    assert_eq!(target_backend.metrics_snapshot().get_bytes, 0);

    let restored = open_store("r2_cold", bucket_root, &restored_common, bucket_mem);
    assert_eq!(read_all(&restored, "db/t/p1/data.bin"), payload);
}

#[test]
fn remote_incremental_backup_reuses_base_keys_and_heals_missing_base_blob() {
    let tmp = TempDir::new().unwrap();
    let bucket_mem = Arc::new(InMemory::new());
    let bucket_root = "r2:https://acct.r2.cloudflarestorage.com:prod-bucket";
    let live_meta = tmp.path().join("live_meta");
    let common = make_common(&live_meta, "cluster-a/shard-1");

    let live = open_store("r2_cold", bucket_root, &common, Arc::clone(&bucket_mem));
    write_part_file(&live, "db/t/p1", "col.bin", b"part-one");
    live.checkpoint_metadata().unwrap();

    let backend = make_backend(bucket_root, "cluster-a/shard-1", Arc::clone(&bucket_mem));
    let b1_dir = tmp.path().join("b1/disks/r2_cold");
    let s1 = backup_object_disk(
        &live_meta,
        &backend,
        true,
        &b1_dir,
        ObjectBackupTarget::Remote {
            target_backend: &backend,
            target_prefix: "backups/day1/r2_cold",
            target_connection: None,
        },
        None,
    )
    .unwrap();
    assert_eq!(s1.copied_blobs, 1);
    assert_eq!(s1.reused_blobs, 0);

    // Add p2 and take incremental backup B2 reusing p1 from day1.
    write_part_file(&live, "db/t/p2", "col.bin", b"part-two");
    live.checkpoint_metadata().unwrap();
    let b2_dir = tmp.path().join("b2/disks/r2_cold");
    let s2 = backup_object_disk(
        &live_meta,
        &backend,
        true,
        &b2_dir,
        ObjectBackupTarget::Remote {
            target_backend: &backend,
            target_prefix: "backups/day2/r2_cold",
            target_connection: None,
        },
        Some(ObjectBaseBackup::Remote {
            disk_dir: &b1_dir,
            bucket_root,
        }),
    )
    .unwrap();
    assert_eq!(s2.blob_count, 2);
    assert_eq!(s2.reused_blobs, 1);
    assert_eq!(s2.copied_blobs, 1);

    // Simulate someone deleting day1's remote blob: B3 must detect via HEAD and re-copy from live.
    let b1_snap = ObjectMetadataSnapshot::load_checkpoint_file(&b1_dir.join("meta.ckpt")).unwrap();
    let day1_key = b1_snap.blobs()[0].remote_key.clone();
    backend.delete_batch(&[day1_key]).unwrap();

    let b3_dir = tmp.path().join("b3/disks/r2_cold");
    let s3 = backup_object_disk(
        &live_meta,
        &backend,
        true,
        &b3_dir,
        ObjectBackupTarget::Remote {
            target_backend: &backend,
            target_prefix: "backups/day3/r2_cold",
            target_connection: None,
        },
        Some(ObjectBaseBackup::Remote {
            disk_dir: &b1_dir,
            bucket_root,
        }),
    )
    .unwrap();
    assert_eq!(s3.blob_count, 2);
    assert_eq!(s3.reused_blobs, 0);
    assert_eq!(s3.copied_blobs, 2);

    // Delete live data via GC and restore B3 cleanly.
    let live_snap =
        ObjectMetadataSnapshot::load_checkpoint_file(&live_meta.join("meta.ckpt")).unwrap();
    assert_eq!(live_snap.blobs().len(), 2);
    live.remove_dir("db/t/p1").unwrap();
    live.remove_dir("db/t/p2").unwrap();
    let _ = live.run_gc_now();
    assert_eq!(live.run_gc_now(), 0);
    for blob in live_snap.blobs() {
        assert!(live.backend().head(&blob.remote_key).unwrap().is_none());
    }
    drop(live);

    let restored_meta = tmp.path().join("restored_meta");
    let restored_common = make_common(&restored_meta, "cluster-a/restored");
    let target_backend = make_backend(bucket_root, "cluster-a/restored", Arc::clone(&bucket_mem));
    restore_object_disk(
        &b3_dir,
        &restored_meta,
        &target_backend,
        ObjectRestoreSource::Remote {
            source_backend: &target_backend,
            backup_bucket_root: bucket_root,
        },
    )
    .unwrap();

    let restored = open_store("r2_cold", bucket_root, &restored_common, bucket_mem);
    assert_eq!(read_all(&restored, "db/t/p1/col.bin"), b"part-one");
    assert_eq!(read_all(&restored, "db/t/p2/col.bin"), b"part-two");
}

#[test]
fn cross_bucket_remote_connection_backup_survives_source_bucket_loss() {
    let tmp = TempDir::new().unwrap();
    let prod_mem = Arc::new(InMemory::new());
    let dr_mem = Arc::new(InMemory::new());
    let prod_root = "r2:https://acct.r2.cloudflarestorage.com:prod-bucket";
    let dr_root = "s3:aws:us-west-2:dr-backup-bucket";

    let live_meta = tmp.path().join("live_meta");
    let common = make_common(&live_meta, "shard-1");
    let payload: Vec<u8> = (0..(200 * 1024)).map(|i| ((i * 7) % 256) as u8).collect();

    let live = open_store("r2_cold", prod_root, &common, Arc::clone(&prod_mem));
    write_part_file(&live, "db/t/p1", "big.bin", &payload);
    live.checkpoint_metadata().unwrap();

    let dr_backend = make_backend(dr_root, "daily", Arc::clone(&dr_mem));
    let backup_dir = tmp.path().join("b_dr/disks/r2_cold");
    let summary = backup_object_disk(
        &live_meta,
        live.backend(),
        true,
        &backup_dir,
        ObjectBackupTarget::Remote {
            target_backend: &dr_backend,
            target_prefix: "daily/2026-12-19/r2_cold",
            target_connection: Some("dr_s3"),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        summary.blob_storage,
        ObjectBackupStorageKind::RemoteConnection
    );
    assert_eq!(summary.remote_connection.as_deref(), Some("dr_s3"));
    assert_eq!(summary.copied_blobs, 1);

    // Completely discard the production bucket and restore from DR bucket into a third bucket.
    drop(live);
    drop(prod_mem);

    let new_mem = Arc::new(InMemory::new());
    let new_root = "r2:https://acct.r2.cloudflarestorage.com:new-prod";
    let restored_meta = tmp.path().join("restored_meta");
    let restored_common = make_common(&restored_meta, "shard-1");
    let new_backend = make_backend(new_root, "shard-1", Arc::clone(&new_mem));

    let restore_summary = restore_object_disk(
        &backup_dir,
        &restored_meta,
        &new_backend,
        ObjectRestoreSource::Remote {
            source_backend: &dr_backend,
            backup_bucket_root: dr_root,
        },
    )
    .unwrap();
    assert_eq!(restore_summary.restored_blobs, 1);
    assert_eq!(restore_summary.native_copied_blobs, 0);

    let restored = open_store("r2_cold", new_root, &restored_common, new_mem);
    assert_eq!(read_all(&restored, "db/t/p1/big.bin"), payload);
}

#[test]
fn prefix_overlap_and_blob_corruption_are_rejected() {
    assert!(prefixes_overlap_live_namespace(
        "cluster-a/shard-1",
        "cluster-a/shard-1"
    ));
    assert!(prefixes_overlap_live_namespace(
        "cluster-a/shard-1",
        "cluster-a/shard-1/backups"
    ));
    assert!(prefixes_overlap_live_namespace(
        "cluster-a/shard-1",
        "cluster-a"
    ));
    assert!(!prefixes_overlap_live_namespace(
        "cluster-a/shard-1",
        "backups/2026-12-19/r2_cold"
    ));
    assert!(prefixes_overlap_live_namespace("", "blobs/2026"));
    assert!(prefixes_overlap_live_namespace("", "_meta/2026"));
    assert!(!prefixes_overlap_live_namespace(
        "",
        "backups/2026-12-19/r2_cold"
    ));

    let tmp = TempDir::new().unwrap();
    let bucket_mem = Arc::new(InMemory::new());
    let bucket_root = "r2:https://acct.r2.cloudflarestorage.com:prod-bucket";
    let live_meta = tmp.path().join("live_meta");
    let common = make_common(&live_meta, "cluster-a/shard-1");

    let live = open_store("r2_cold", bucket_root, &common, Arc::clone(&bucket_mem));
    write_part_file(&live, "db/t/p1", "col.bin", b"valid-data");
    live.checkpoint_metadata().unwrap();

    // Overlapping same-bucket remote prefix must fail with InvalidArgument.
    let err = backup_object_disk(
        &live_meta,
        live.backend(),
        true,
        &tmp.path().join("bad_remote"),
        ObjectBackupTarget::Remote {
            target_backend: live.backend(),
            target_prefix: "cluster-a/shard-1/sub",
            target_connection: None,
        },
        None,
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

    // Corrupt a locally backed-up blob and verify restore rejects it with ChecksumDoesntMatch.
    let local_dir = tmp.path().join("local_b/disks/r2_cold");
    backup_object_disk(
        &live_meta,
        live.backend(),
        true,
        &local_dir,
        ObjectBackupTarget::Local,
        None,
    )
    .unwrap();
    let snap = ObjectMetadataSnapshot::load_checkpoint_file(&local_dir.join("meta.ckpt")).unwrap();
    let blob_file = local_blob_path(&local_dir, snap.blobs()[0].blob_id);
    let mut bytes = fs::read(&blob_file).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&blob_file, bytes).unwrap();

    let target_backend = make_backend(bucket_root, "restored", Arc::new(InMemory::new()));
    let err = restore_object_disk(
        &local_dir,
        &tmp.path().join("restored_meta"),
        &target_backend,
        ObjectRestoreSource::Local,
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::ChecksumDoesntMatch);
}
