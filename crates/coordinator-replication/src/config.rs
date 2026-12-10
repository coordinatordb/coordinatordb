/*!
 * Declarative configuration types for per-shard replication, durability modes,
 * read preferences, and retention/throttling budgets.
 */

/** Operational role of a CoordinatorDB server within its own shard (`<cluster><self><role>`). */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum NodeRoleKind {
    /** Accepts reads and writes for its shard and pushes changes to `<self><replicas>`. */
    #[default]
    Primary,
    /** Read-only replica accepting replicated streams from its shard primary. */
    Replica,
}

impl NodeRoleKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Replica => "replica",
        }
    }
}

/** Write durability mode when `<self><replicas>` is configured on a primary. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReplicationMode {
    /** Return `OK` immediately after local commit and log append; stream in background. */
    #[default]
    Async,
    /** Wait for at least `min_sync_replicas` ACKs before returning `OK` to the client. */
    SemiSync,
}

impl ReplicationMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Async => "async",
            Self::SemiSync => "semi_sync",
        }
    }
}

/** Durability level required on a replica before sending an ACK back to primary. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AckLevel {
    /** ACK once payload bytes and checksums are validated and buffered. */
    Received,
    /** ACK only after the replicated change is published and synced to replica storage. */
    #[default]
    Durable,
}

impl AckLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Received => "received",
            Self::Durable => "durable",
        }
    }
}

/** Behavior when `semi_sync` cannot collect `min_sync_replicas` ACKs within `sync_timeout_ms`. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnSyncTimeout {
    /** Return `TIMEOUT_EXCEEDED` to the client. */
    #[default]
    Fail,
    /** Log a warning and return `OK`, continuing asynchronously. */
    DegradeToAsync,
}

impl OnSyncTimeout {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::DegradeToAsync => "degrade_to_async",
        }
    }
}

/** How `SELECT` queries pick between a remote shard's primary and its healthy replicas. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadPreference {
    /** Always try primary first, falling back to healthy replicas on failure. */
    #[default]
    PrimaryFirst,
    /** Prefer healthy replicas within `max_replication_lag_ms`, falling back to primary. */
    PreferReplica,
    /** Round-robin across primary and healthy replicas within `max_replication_lag_ms`. */
    RoundRobin,
}

impl ReadPreference {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PrimaryFirst => "primary_first",
            Self::PreferReplica => "prefer_replica",
            Self::RoundRobin => "round_robin",
        }
    }
}

/** Full replication configuration parsed from `<cluster><defaults><replication>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationConfig {
    pub mode: ReplicationMode,
    pub min_sync_replicas: usize,
    pub ack_level: AckLevel,
    pub sync_timeout_ms: u64,
    pub on_sync_timeout: OnSyncTimeout,
    pub read_preference: ReadPreference,
    /** Maximum tolerated replication lag in ms when routing non-fallback reads (`0` = unlimited). */
    pub max_replication_lag_ms: u64,
    /** Whether to allow reading a stale replica when the shard primary is completely offline. */
    pub allow_stale_fallback: bool,
    /** Maximum bytes retained by the primary's segmented replication log before GC. */
    pub max_log_bytes: u64,
    /** Maximum age in seconds of old log segments eligible for GC (`0` = size-based only). */
    pub log_retention_sec: u64,
    /** Soft byte budget for pinning recently replaced MergeColumns parts for catching-up replicas. */
    pub pin_max_bytes: u64,
    /** Bandwidth ceiling in bytes/sec during online snapshot bootstrap (`0` = unlimited). */
    pub max_bootstrap_bytes_per_sec: u64,
    /** Maximum number of in-flight replication entries per replica stream. */
    pub max_inflight_entries: usize,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            mode: ReplicationMode::Async,
            min_sync_replicas: 1,
            ack_level: AckLevel::Durable,
            sync_timeout_ms: 2_000,
            on_sync_timeout: OnSyncTimeout::Fail,
            read_preference: ReadPreference::PrimaryFirst,
            max_replication_lag_ms: 5_000,
            allow_stale_fallback: true,
            max_log_bytes: 2 * 1024 * 1024 * 1024, // 2 GiB
            log_retention_sec: 86_400,             // 24 hours
            pin_max_bytes: 512 * 1024 * 1024,      // 512 MiB
            max_bootstrap_bytes_per_sec: 100 * 1024 * 1024, // 100 MiB/s
            max_inflight_entries: 16,
        }
    }
}
