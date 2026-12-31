/*!
 * Pluggable `INSERT` placement policies selecting which eligible shard receives each write.
 *
 * Each policy ranks all live, writable shards whose disk usage is strictly below their
 * individual `max_disk_usage_percent`. Built-in policies are [`MostFreePolicy`] (default)
 * and [`FillLocalFirstPolicy`]; future sharding policies (e.g. key-hash or range) plug
 * into the same [`PlacementPolicy`] trait.
 */

use crate::topology::{PlacementKind, RemoteMember, Topology};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/** Ordered destination candidate returned by a [`PlacementPolicy`]. */
#[derive(Clone)]
pub enum InsertCandidate {
    Local,
    Remote(Arc<RemoteMember>),
}

/** Strategy that orders eligible shards for an incoming `INSERT`. */
pub trait PlacementPolicy: Send + Sync {
    fn select_candidates(&self, topology: &Topology) -> Vec<InsertCandidate>;
}

/** Instantiate the built-in [`PlacementPolicy`] for `kind`. */
pub fn build_policy(kind: PlacementKind) -> Box<dyn PlacementPolicy> {
    match kind {
        PlacementKind::MostFree => Box::new(MostFreePolicy::default()),
        PlacementKind::FillLocalFirst => Box::new(FillLocalFirstPolicy::default()),
    }
}

struct EligibleShard {
    is_local: bool,
    slot_id: usize,
    free_bytes: u64,
    weight: u32,
    candidate: InsertCandidate,
}

fn collect_eligible(topology: &Topology) -> (Vec<EligibleShard>, usize) {
    let snap = topology.snapshot();
    let mut eligible = Vec::with_capacity(1 + snap.remote_shards.len());
    let local_h = topology.local_health();
    if local_h.alive
        && !local_h.readonly
        && !local_h.draining
        && local_h.used_percent() < snap.self_config.max_disk_usage_percent
    {
        eligible.push(EligibleShard {
            is_local: true,
            slot_id: 0,
            free_bytes: local_h.free_bytes,
            weight: snap.self_config.weight.max(1),
            candidate: InsertCandidate::Local,
        });
    }
    if let Some(primary) = &snap.local_shard_primary {
        let h = primary.health();
        if h.alive
            && !h.readonly
            && !h.draining
            && h.used_percent() < primary.endpoint.max_disk_usage_percent
        {
            eligible.push(EligibleShard {
                is_local: false,
                slot_id: primary.slot_id,
                free_bytes: h.free_bytes,
                weight: primary.endpoint.weight.max(1),
                candidate: InsertCandidate::Remote(Arc::clone(primary)),
            });
        }
    }
    for shard in &snap.remote_shards {
        let h = shard.primary.health();
        if h.alive
            && !h.readonly
            && !h.draining
            && h.used_percent() < shard.primary.endpoint.max_disk_usage_percent
        {
            eligible.push(EligibleShard {
                is_local: false,
                slot_id: shard.primary.slot_id,
                free_bytes: h.free_bytes,
                weight: shard.primary.endpoint.weight.max(1),
                candidate: InsertCandidate::Remote(Arc::clone(&shard.primary)),
            });
        }
    }
    (eligible, snap.all_remote_members.len() + 1)
}

/**
 * Pick the live shard with the most free bytes, using a 1% relative tie band around the
 * freest shard so minor OS filesystem fluctuations do not pin all inserts onto one node.
 */
#[derive(Default)]
pub struct MostFreePolicy {
    tie_cursor: AtomicUsize,
}

impl PlacementPolicy for MostFreePolicy {
    fn select_candidates(&self, topology: &Topology) -> Vec<InsertCandidate> {
        let (mut eligible, total_slots) = collect_eligible(topology);
        if eligible.len() <= 1 {
            return eligible.into_iter().map(|e| e.candidate).collect();
        }
        let max_free = eligible.iter().map(|e| e.free_bytes).max().unwrap_or(0);
        // Quantize deficit below `max_free` in 1% steps (at least 1 byte) so shards within 1%
        // of the freest disk share tier 0 and balance via weight + round-robin tie-breaking.
        let band = (max_free / 100).max(1);
        let rotation = self.tie_cursor.fetch_add(1, Ordering::Relaxed);
        eligible.sort_by(|a, b| {
            let tier_a = max_free.saturating_sub(a.free_bytes) / band;
            let tier_b = max_free.saturating_sub(b.free_bytes) / band;
            tier_a
                .cmp(&tier_b)
                .then_with(|| b.weight.cmp(&a.weight))
                .then_with(|| {
                    let ka = (a.slot_id + total_slots - (rotation % total_slots)) % total_slots;
                    let kb = (b.slot_id + total_slots - (rotation % total_slots)) % total_slots;
                    ka.cmp(&kb)
                })
        });
        eligible.into_iter().map(|e| e.candidate).collect()
    }
}

/** Write locally while below the local disk ceiling, then spill to the freest remote shard. */
#[derive(Default)]
pub struct FillLocalFirstPolicy {
    tie_cursor: AtomicUsize,
}

impl PlacementPolicy for FillLocalFirstPolicy {
    fn select_candidates(&self, topology: &Topology) -> Vec<InsertCandidate> {
        let (mut eligible, total_slots) = collect_eligible(topology);
        if eligible.len() <= 1 {
            return eligible.into_iter().map(|e| e.candidate).collect();
        }
        let rotation = self.tie_cursor.fetch_add(1, Ordering::Relaxed);
        eligible.sort_by(|a, b| {
            b.is_local
                .cmp(&a.is_local)
                .then_with(|| b.free_bytes.cmp(&a.free_bytes))
                .then_with(|| b.weight.cmp(&a.weight))
                .then_with(|| {
                    let ka = (a.slot_id + total_slots - (rotation % total_slots)) % total_slots;
                    let kb = (b.slot_id + total_slots - (rotation % total_slots)) % total_slots;
                    ka.cmp(&kb)
                })
        });
        eligible.into_iter().map(|e| e.candidate).collect()
    }
}
