/*!
 * Per-shard primary-owned data replication engine for CoordinatorDB.
 *
 * Provides:
 * - [`ReplicationConfig`] and role/durability/read-preference policy types;
 * - [`ReplicationLog`]: segmented, CRC32C-verified append-only shard log with crash recovery and GC;
 * - [`ReplicaStateStore`]: durable replica `epoch`/`applied_lsn` progress and promotion fencing;
 * - [`AckTracker`]: live per-replica lag tracking and `semi_sync` quorum waiting;
 * - [`ReplicationHookSlot`]: storage/engine hook installed in `FileStore::caches()`.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod ack;
pub mod config;
pub mod cursor;
pub mod hook;
pub mod log;
pub mod replica_state;

pub use ack::{AckTracker, ReplicationStatusRow};
pub use config::{
    AckLevel, NodeRoleKind, OnSyncTimeout, ReadPreference, ReplicationConfig, ReplicationMode,
};
pub use cursor::{PartRef, ReplicationCursor, ReplicationEntry, ReplicationState};
pub use hook::{ReplicationHookSlot, ReplicationSink};
pub use log::{LogRecord, ReplicationLog};
pub use replica_state::{ReplicaProgress, ReplicaStateStore};

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn entry_encode_decode_roundtrip_all_variants() {
        let entries = vec![
            ReplicationEntry::Ddl {
                db: "analytics".into(),
                sql: "CREATE TABLE t UUID '00000000-0000-0000-0000-000000000001' (id UInt64) ENGINE = ColumnStore ORDER BY id".into(),
            },
            ReplicationEntry::ColumnStoreParts {
                db: "analytics".into(),
                table_id: 42,
                parts: vec![PartRef {
                    partition_id: "all".into(),
                    name: "all_1_5_2_3".into(),
                    min_block: 1,
                    max_block: 5,
                    level: 2,
                    mutation: 3,
                }],
                replace_range: Some((1, 5)),
            },
            ReplicationEntry::ColumnStoreTruncate {
                db: "analytics".into(),
                table_id: 42,
            },
            ReplicationEntry::ColumnStoreDropPartition {
                db: "analytics".into(),
                table_id: 42,
                partition_id: "202612".into(),
            },
            ReplicationEntry::MemoryStoreFrame {
                db: "default".into(),
                table_id: 99,
                sequence: 7,
                frame_bytes: vec![1, 2, 3, 4, 5],
            },
            ReplicationEntry::MemoryStoreGroup {
                db: "default".into(),
                frames: vec![(10, 1, vec![9, 8]), (20, 2, vec![7, 6, 5])],
            },
            ReplicationEntry::SequenceAdvance {
                db: "analytics".into(),
                sequence_id: 777,
                last_value: -1234567890123456789012345i128,
                is_called: true,
            },
        ];

        for entry in entries {
            let encoded = entry.encode();
            let decoded = ReplicationEntry::decode(&encoded).unwrap();
            assert_eq!(decoded, entry);
        }
    }

    #[test]
    fn log_persists_rolls_recovers_torn_tail_and_gcs() {
        let dir = tempfile::tempdir().unwrap();
        {
            let log =
                ReplicationLog::open_with_segment_limit(dir.path(), "node-1", 1, 4096).unwrap();
            for i in 1..=200u64 {
                let (epoch, lsn) = log
                    .append(
                        ReplicationEntry::Ddl {
                            db: "default".into(),
                            sql: format!("CREATE TABLE t_{i} (id UInt64) ENGINE = MemoryStore -- padding-padding-padding"),
                        },
                        false,
                    )
                    .unwrap();
                assert_eq!(epoch, 1);
                assert_eq!(lsn, i);
            }
            assert_eq!(log.head(), (1, 200, 1));
            let rec = log.read_entry(150).unwrap().unwrap();
            assert_eq!(rec.lsn, 150);

            // Simulate a crash leaving a torn trailing frame in the active segment.
            let segs: Vec<_> = std::fs::read_dir(dir.path().join("replication"))
                .unwrap()
                .filter_map(|e| {
                    let p = e.ok()?.path();
                    p.file_name()?
                        .to_string_lossy()
                        .starts_with("repl-")
                        .then_some(p)
                })
                .collect();
            assert!(segs.len() >= 2, "expected segment rollover");
            let mut last = segs;
            last.sort();
            let mut f = OpenOptions::new()
                .append(true)
                .open(last.last().unwrap())
                .unwrap();
            f.write_all(&[0x00, 0x00, 0x01, 0x00, 0xDE, 0xAD]).unwrap();
        }

        // Reopen must recover cleanly to LSN 200 and truncate the torn tail.
        let reopened =
            ReplicationLog::open_with_segment_limit(dir.path(), "node-1", 1, 4096).unwrap();
        assert_eq!(reopened.head(), (1, 200, 1));
        assert_eq!(reopened.read_entry(200).unwrap().unwrap().lsn, 200);

        // GC segments acknowledged up to LSN 180.
        let removed = reopened.gc(Some(180), 0, 0).unwrap();
        assert!(removed >= 1);
        let (_, head, min) = reopened.head();
        assert_eq!(head, 200);
        assert!(min > 1);
        assert!(reopened.read_entry(1).unwrap().is_none());
        assert!(reopened.read_entry(200).unwrap().is_some());
    }

    #[test]
    fn log_fencing_blocks_writes_and_promotion_bumps_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let log = ReplicationLog::open(dir.path(), "node-2", 1).unwrap();
        assert_eq!(
            log.append(
                ReplicationEntry::Ddl {
                    db: "default".into(),
                    sql: "SELECT 1".into()
                },
                false
            )
            .unwrap(),
            (1, 1)
        );

        assert!(log.fence_if_stale(2).unwrap());
        assert!(log.is_fenced());
        let err = log
            .append(
                ReplicationEntry::Ddl {
                    db: "default".into(),
                    sql: "SELECT 2".into(),
                },
                false,
            )
            .unwrap_err();
        assert_eq!(err.error_code(), coordinator_types::ErrorCode::ReadOnly);

        // Promoting to epoch 3 clears fencing, purges stale pre-promotion segments, and advances epoch.
        let (epoch, head) = log.promote_to(3, 10).unwrap();
        assert_eq!((epoch, head), (3, 10));
        assert_eq!(log.head(), (3, 10, 11));
        assert!(log.read_entry(1).unwrap().is_none());
        assert!(!log.is_fenced());
        assert_eq!(
            log.append(
                ReplicationEntry::Ddl {
                    db: "default".into(),
                    sql: "SELECT 3".into()
                },
                false
            )
            .unwrap(),
            (3, 11)
        );
        assert_eq!(log.head(), (3, 11, 11));
        drop(log);

        // Reopening after promotion must preserve `min_lsn = 11` and never resurrect
        // stale pre-promotion entries or expose an LSN gap to lagging replicas.
        let reopened = ReplicationLog::open(dir.path(), "node-2", 1).unwrap();
        assert_eq!(reopened.head(), (3, 11, 11));
        assert!(reopened.read_entry(1).unwrap().is_none());
        let rec = reopened.read_entry(11).unwrap().unwrap();
        assert_eq!((rec.epoch, rec.lsn), (3, 11));
    }

    #[test]
    fn reopen_purges_stale_pre_promotion_segment_after_mid_promote_crash() {
        let dir = tempfile::tempdir().unwrap();
        let saved_segment;
        {
            let log = ReplicationLog::open(dir.path(), "node-3", 1).unwrap();
            for i in 1..=2u64 {
                log.append(
                    ReplicationEntry::Ddl {
                        db: "default".into(),
                        sql: format!("SELECT {i}"),
                    },
                    true,
                )
                .unwrap();
            }
            let seg_path = dir.path().join("replication/repl-0000000001.log");
            saved_segment = std::fs::read(&seg_path).unwrap();
            log.promote_to(3, 10).unwrap();
            // Simulate a crash right after `state.meta` was updated to `(epoch=3, head=10)`
            // by restoring the pre-promotion segment file on disk before reopening.
            std::fs::write(&seg_path, &saved_segment).unwrap();
        }

        let reopened = ReplicationLog::open(dir.path(), "node-3", 1).unwrap();
        assert_eq!(reopened.head(), (3, 10, 11));
        assert!(reopened.read_entry(1).unwrap().is_none());
        assert!(reopened.read_entry(2).unwrap().is_none());
        assert_eq!(
            reopened
                .append(
                    ReplicationEntry::Ddl {
                        db: "default".into(),
                        sql: "SELECT 11".into(),
                    },
                    true,
                )
                .unwrap(),
            (3, 11)
        );
        assert_eq!(reopened.head(), (3, 11, 11));
    }

    #[test]
    fn replica_state_enforces_shard_and_epoch_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let store = ReplicaStateStore::open(dir.path(), "node-2").unwrap();
        let p = store.accept_handshake("node-2", 1).unwrap();
        assert_eq!(p.epoch, 1);
        assert_eq!(p.applied_lsn, 0);

        store.record_applied(1, 42, true).unwrap();
        // Wrong shard rejected.
        assert!(store.accept_handshake("node-3", 1).is_err());
        // Higher epoch accepted.
        let p2 = store.accept_handshake("node-2", 2).unwrap();
        assert_eq!(p2.epoch, 2);
        // Stale epoch 1 now fenced!
        assert_eq!(
            store
                .accept_handshake("node-2", 1)
                .unwrap_err()
                .error_code(),
            coordinator_types::ErrorCode::ReadOnly
        );

        // Promotion bumps epoch to 3 and rejects further incoming replication.
        let (new_epoch, lsn) = store.promote().unwrap();
        assert_eq!((new_epoch, lsn), (3, 42));
        assert_eq!(
            store
                .accept_handshake("node-2", 3)
                .unwrap_err()
                .error_code(),
            coordinator_types::ErrorCode::ReadOnly
        );
        assert_eq!(
            store.record_applied(3, 43, true).unwrap_err().error_code(),
            coordinator_types::ErrorCode::ReadOnly
        );
        assert_eq!(
            store
                .reset_for_bootstrap("node-2", 3, 100)
                .unwrap_err()
                .error_code(),
            coordinator_types::ErrorCode::ReadOnly
        );
        let after = store.snapshot();
        assert!(after.promoted);
        assert_eq!(after.epoch, 3);
        assert_eq!(after.applied_lsn, 42);
    }

    #[test]
    fn ack_tracker_semi_sync_wakes_on_quorum_and_times_out() {
        let tracker = Arc::new(AckTracker::new(&["r1".into(), "r2".into()]));
        let err = tracker
            .wait_for_quorum(1, 5, 1, Duration::from_millis(30))
            .unwrap_err();
        assert_eq!(
            err.error_code(),
            coordinator_types::ErrorCode::TimeoutExceeded
        );

        let t2 = Arc::clone(&tracker);
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(25));
            t2.record_ack("r1", 1, 5, None);
        });
        tracker
            .wait_for_quorum(1, 5, 1, Duration::from_millis(500))
            .unwrap();
        handle.join().unwrap();

        let rows = tracker.snapshot_rows("node-1", 5);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].peer_id, "r1");
        assert_eq!(rows[0].acked_lsn, 5);
        assert_eq!(rows[0].lag_lsn, 0);
        assert_eq!(rows[1].peer_id, "r2");
        assert_eq!(rows[1].lag_lsn, 5);
    }
}
