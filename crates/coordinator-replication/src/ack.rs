/*!
 * Live per-replica replication progress, `semi_sync` ACK waiting, and status snapshots for
 * `system.replication_status`.
 */

use crate::cursor::ReplicationState;
use crate::log::{unix_now_ms, unix_now_secs};
use coordinator_types::{Error, ErrorCode, Result};
use std::collections::BTreeMap;
use std::sync::{Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

/** One row exposed by `system.replication_status`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationStatusRow {
    pub shard_id: String,
    pub peer_id: String,
    pub role: String,
    pub state: ReplicationState,
    pub epoch: u64,
    pub head_lsn: u64,
    pub sent_lsn: u64,
    pub acked_lsn: u64,
    pub applied_lsn: u64,
    pub lag_lsn: u64,
    pub lag_ms: u64,
    pub bytes_sent: u64,
    pub last_ack_at: Option<u64>,
    pub last_error: String,
}

#[derive(Debug, Clone)]
struct PeerProgress {
    peer_id: String,
    state: ReplicationState,
    epoch: u64,
    acked_epoch: u64,
    sent_lsn: u64,
    acked_lsn: u64,
    bytes_sent: u64,
    lag_ms: u64,
    last_ack_at: Option<u64>,
    last_error: String,
}

impl PeerProgress {
    fn new(peer_id: String) -> Self {
        Self {
            peer_id,
            state: ReplicationState::Connecting,
            epoch: 0,
            acked_epoch: 0,
            sent_lsn: 0,
            acked_lsn: 0,
            bytes_sent: 0,
            lag_ms: 0,
            last_ack_at: None,
            last_error: String::new(),
        }
    }
}

/** Tracks live ACKs from every configured replica of a primary shard. */
pub struct AckTracker {
    peers: Mutex<BTreeMap<String, PeerProgress>>,
    acked: Condvar,
}

impl AckTracker {
    pub fn new(replica_ids: &[String]) -> Self {
        let mut map = BTreeMap::new();
        for id in replica_ids {
            map.insert(id.clone(), PeerProgress::new(id.clone()));
        }
        Self {
            peers: Mutex::new(map),
            acked: Condvar::new(),
        }
    }

    /** Ensure a peer entry exists (used if a replica is added dynamically). */
    pub fn ensure_peer(&self, peer_id: &str) {
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        g.entry(peer_id.to_owned())
            .or_insert_with(|| PeerProgress::new(peer_id.to_owned()));
    }

    /** Reconcile the tracked replica peer set to match `replica_ids` after dynamic topology changes. */
    pub fn set_peers(&self, replica_ids: &[String]) {
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        g.retain(|id, _| replica_ids.iter().any(|r| r == id));
        for id in replica_ids {
            g.entry(id.clone())
                .or_insert_with(|| PeerProgress::new(id.clone()));
        }
        self.acked.notify_all();
    }

    /** Update the peer's lifecycle state and optional error text. */
    pub fn set_state(&self, peer_id: &str, state: ReplicationState, error: impl Into<String>) {
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = g
            .entry(peer_id.to_owned())
            .or_insert_with(|| PeerProgress::new(peer_id.to_owned()));
        entry.state = state;
        entry.last_error = error.into();
        self.acked.notify_all();
    }

    /** Record bytes and LSN dispatched to `peer_id`. */
    pub fn note_sent(&self, peer_id: &str, epoch: u64, lsn: u64, bytes: u64) {
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = g
            .entry(peer_id.to_owned())
            .or_insert_with(|| PeerProgress::new(peer_id.to_owned()));
        if epoch < entry.epoch {
            return;
        }
        if epoch > entry.epoch {
            entry.epoch = epoch;
            entry.sent_lsn = lsn;
        } else {
            entry.sent_lsn = entry.sent_lsn.max(lsn);
        }
        entry.bytes_sent = entry.bytes_sent.saturating_add(bytes);
    }

    /** Record a durable/received ACK from `peer_id` for `(epoch, lsn)` and wake waiters. */
    pub fn record_ack(&self, peer_id: &str, epoch: u64, lsn: u64, entry_ts_ms: Option<u64>) {
        let now_ms = unix_now_ms();
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = g
            .entry(peer_id.to_owned())
            .or_insert_with(|| PeerProgress::new(peer_id.to_owned()));
        if epoch < entry.acked_epoch {
            return;
        }
        if epoch > entry.acked_epoch {
            entry.acked_epoch = epoch;
            entry.acked_lsn = lsn;
        } else {
            entry.acked_lsn = entry.acked_lsn.max(lsn);
        }
        if epoch > entry.epoch {
            entry.epoch = epoch;
            entry.sent_lsn = lsn;
        } else if epoch == entry.epoch {
            entry.sent_lsn = entry.sent_lsn.max(lsn);
        }
        entry.state = ReplicationState::Streaming;
        entry.last_ack_at = Some(unix_now_secs());
        entry.last_error.clear();
        if let Some(ts) = entry_ts_ms {
            entry.lag_ms = now_ms.saturating_sub(ts);
        } else {
            entry.lag_ms = 0;
        }
        self.acked.notify_all();
    }

    /** Lowest `acked_lsn` across currently streaming replicas (used as a soft GC watermark). */
    pub fn min_streaming_acked_lsn(&self) -> Option<u64> {
        let g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        g.values()
            .filter(|p| p.state == ReplicationState::Streaming && p.acked_lsn > 0)
            .map(|p| p.acked_lsn)
            .min()
    }

    /** Number of configured replicas tracked. */
    pub fn peer_count(&self) -> usize {
        self.peers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /**
     * Block until at least `min_replicas` peers have ACKed `lsn` in `epoch`, or until
     * `timeout` expires.
     */
    pub fn wait_for_quorum(
        &self,
        epoch: u64,
        lsn: u64,
        min_replicas: usize,
        timeout: Duration,
    ) -> Result<()> {
        if min_replicas == 0 || lsn == 0 {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let count = g
                .values()
                .filter(|p| p.acked_epoch >= epoch && p.acked_lsn >= lsn)
                .count();
            if count >= min_replicas {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    format!(
                        "semi-sync replication timed out waiting for {min_replicas} replica(s) to ACK LSN {lsn} (got {count})"
                    ),
                ));
            }
            let (guard, _) = self
                .acked
                .wait_timeout(g, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            g = guard;
        }
    }

    /** Wait until all currently configured replicas have ACKed `target_lsn` (for `SYSTEM SYNC REPLICA`). */
    pub fn wait_all_caught_up(&self, epoch: u64, target_lsn: u64, timeout: Duration) -> Result<()> {
        if target_lsn == 0 {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        let mut g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let total = g.len();
            let count = g
                .values()
                .filter(|p| p.acked_epoch >= epoch && p.acked_lsn >= target_lsn)
                .count();
            if count == total {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::new(
                    ErrorCode::TimeoutExceeded,
                    format!(
                        "semi-sync replication timed out waiting for {total} replica(s) to ACK LSN {target_lsn} (got {count})"
                    ),
                ));
            }
            let (guard, _) = self
                .acked
                .wait_timeout(g, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            g = guard;
        }
    }

    /** Snapshot all tracked primary->replica streams for `system.replication_status`. */
    pub fn snapshot_rows(&self, shard_id: &str, head_lsn: u64) -> Vec<ReplicationStatusRow> {
        let g = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        g.values()
            .map(|p| ReplicationStatusRow {
                shard_id: shard_id.to_owned(),
                peer_id: p.peer_id.clone(),
                role: "primary".to_owned(),
                state: p.state,
                epoch: p.epoch,
                head_lsn,
                sent_lsn: p.sent_lsn,
                acked_lsn: p.acked_lsn,
                applied_lsn: p.acked_lsn,
                lag_lsn: head_lsn.saturating_sub(p.acked_lsn),
                lag_ms: if head_lsn <= p.acked_lsn { 0 } else { p.lag_ms },
                bytes_sent: p.bytes_sent,
                last_ack_at: p.last_ack_at,
                last_error: p.last_error.clone(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn epoch_advance_resets_stale_higher_lsn_from_previous_epoch() {
        let tracker = AckTracker::new(&["r1".to_owned()]);
        tracker.note_sent("r1", 1, 500, 1024);
        tracker.record_ack("r1", 1, 500, None);

        // After failover/re-bootstrap into epoch 2 starting at LSN 10, stale epoch-1 LSN 500
        // must NOT satisfy a semi-sync wait for epoch 2, LSN 15.
        tracker.note_sent("r1", 2, 10, 64);
        tracker.record_ack("r1", 2, 10, None);

        let err = tracker
            .wait_for_quorum(2, 15, 1, Duration::from_millis(20))
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::TimeoutExceeded);

        let rows = tracker.snapshot_rows("s1", 15);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].epoch, 2);
        assert_eq!(rows[0].sent_lsn, 10);
        assert_eq!(rows[0].acked_lsn, 10);
        assert_eq!(rows[0].lag_lsn, 5);

        // Once epoch 2 reaches LSN 15, quorum wait succeeds immediately.
        tracker.record_ack("r1", 2, 15, None);
        tracker
            .wait_for_quorum(2, 15, 1, Duration::from_millis(20))
            .unwrap();
    }

    #[test]
    fn wait_all_caught_up_re_evaluates_peers_removed_via_set_peers() {
        let tracker = Arc::new(AckTracker::new(&["r1".to_owned(), "r2".to_owned()]));
        tracker.record_ack("r1", 1, 10, None);

        let t = Arc::clone(&tracker);
        let updater = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            t.set_peers(&["r1".to_owned()]);
        });

        tracker
            .wait_all_caught_up(1, 10, Duration::from_secs(2))
            .unwrap();
        updater.join().unwrap();
    }
}
