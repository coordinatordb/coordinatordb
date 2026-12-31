/*!
 * Cluster compatibility versions, native wire capability bitmasks, and on-disk
 * format version windows shared across all CoordinatorDB layers.
 *
 * Keeping these primitives in `coordinator-types` lets storage engines, the Raft
 * metastore, cluster routing, SQL execution, and network transports reason about
 * rolling-upgrade compatibility without introducing circular dependencies.
 */

use crate::{Error, ErrorCode, Result};
use std::fmt;
use std::str::FromStr;

/**
 * Logical cluster compatibility version governing Raft commands, wire features,
 * and on-disk format writes during zero-downtime rolling upgrades.
 *
 * A binary supports a contiguous range `[BINARY_MIN_CLUSTER_VERSION, BINARY_MAX_CLUSTER_VERSION]`.
 * While a cluster contains mixed node versions, its authoritative `active` cluster version
 * stays at the older value so upgraded nodes remain rollback-safe until every member runs
 * the new binary and an operator (or auto-finalizer) commits `SYSTEM UPGRADE CLUSTER FINALIZE`.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClusterVersion {
    pub major: u16,
    pub minor: u16,
}

impl ClusterVersion {
    /** Baseline cluster compatibility version spoken by CoordinatorDB 0.1.49 (protocol v23). */
    pub const V0_49: Self = Self::new(0, 49);
    /** Cluster compatibility version adding negotiated v24 wire capabilities and version gating. */
    pub const V0_50: Self = Self::new(0, 50);

    /** Oldest cluster version this binary can interoperate with during a rolling upgrade. */
    pub const BINARY_MIN_CLUSTER_VERSION: Self = Self::V0_49;
    /** Newest cluster version this binary can activate once every cluster node has upgraded. */
    pub const BINARY_MAX_CLUSTER_VERSION: Self = Self::V0_50;

    /** Construct a compatibility version from explicit `(major, minor)` components. */
    pub const fn new(major: u16, minor: u16) -> Self {
        Self { major, minor }
    }

    /** Pack `(major, minor)` into a monotonic 32-bit integer (`major << 16 | minor`). */
    pub const fn as_u32(self) -> u32 {
        ((self.major as u32) << 16) | (self.minor as u32)
    }

    /** Unpack a 32-bit value produced by [`Self::as_u32`]. */
    pub const fn from_u32(raw: u32) -> Self {
        Self {
            major: (raw >> 16) as u16,
            minor: (raw & 0xFFFF) as u16,
        }
    }

    /** Return whether `self` falls inside this binary's supported compatibility window. */
    pub const fn is_supported_by_binary(self) -> bool {
        self.as_u32() >= Self::BINARY_MIN_CLUSTER_VERSION.as_u32()
            && self.as_u32() <= Self::BINARY_MAX_CLUSTER_VERSION.as_u32()
    }

    /**
     * Parse a `"<major>.<minor>"` cluster version literal (for example `"0.50"`).
     *
     * # Errors
     *
     * Returns [`ErrorCode::InvalidArgument`] when `text` is not two non-negative `u16`
     * integers separated by a single `.`.
     */
    pub fn parse_str(text: &str) -> Result<Self> {
        let trimmed = text.trim();
        let Some((major_str, minor_str)) = trimmed.split_once('.') else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("invalid cluster version '{text}': expected '<major>.<minor>'"),
            ));
        };
        if minor_str.contains('.') {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("invalid cluster version '{text}': expected '<major>.<minor>'"),
            ));
        }
        let major = major_str.parse::<u16>().map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("invalid cluster version '{text}': invalid major component"),
            )
        })?;
        let minor = minor_str.parse::<u16>().map_err(|_| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("invalid cluster version '{text}': invalid minor component"),
            )
        })?;
        Ok(Self::new(major, minor))
    }
}

impl Default for ClusterVersion {
    /**
     * Default to [`Self::V0_49`] so metastore states loaded from pre-upgrade snapshots
     * (which omitted the `cluster_version` field) safely stay at the previous baseline
     * until explicitly finalized.
     */
    fn default() -> Self {
        Self::V0_49
    }
}

impl fmt::Display for ClusterVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl FromStr for ClusterVersion {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse_str(s)
    }
}

/**
 * Bitmask of native wire protocol capabilities negotiated during `REQUEST_HELLO`.
 *
 * Unknown capability bits advertised by a newer peer are stripped automatically via
 * bitwise intersection (`client.intersect(server)`), allowing forward-compatible
 * rolling upgrades across adjacent protocol releases.
 */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct WireCapabilities(u64);

impl WireCapabilities {
    /** No optional capabilities enabled. */
    pub const EMPTY: Self = Self(0);
    /** End-user `ExecutionIdentity` propagation on inter-node shard RPCs (protocol v23+). */
    pub const EXECUTION_IDENTITY: Self = Self(1 << 0);
    /** Range-based HELLO version negotiation and extensible TLV trailers (protocol v24+). */
    pub const PROTOCOL_NEGOTIATION: Self = Self(1 << 1);
    /** Raft cluster-version upgrade gating (`UpdateNodeVersion`, `FinalizeClusterUpgrade`). */
    pub const CLUSTER_VERSION_GATE: Self = Self(1 << 2);
    /** `NODE_STATUS_FLAG_DRAINING` and version metadata keys in `REQUEST_NODE_STATUS`. */
    pub const DRAINING_STATUS_FLAG: Self = Self(1 << 3);

    /** Implicit capabilities of a legacy protocol v23 (`0.1.49`) peer. */
    pub const V23_DEFAULT: Self = Self(Self::EXECUTION_IDENTITY.0);

    /** Full capability set supported by this build (protocol v24). */
    pub const CURRENT: Self = Self(
        Self::EXECUTION_IDENTITY.0
            | Self::PROTOCOL_NEGOTIATION.0
            | Self::CLUSTER_VERSION_GATE.0
            | Self::DRAINING_STATUS_FLAG.0,
    );

    /** Construct from a raw 64-bit wire mask. */
    pub const fn from_bits(bits: u64) -> Self {
        Self(bits)
    }

    /** Raw 64-bit representation for wire encoding and metrics. */
    pub const fn bits(self) -> u64 {
        self.0
    }

    /** Return whether every bit in `flag` is enabled in `self`. */
    pub const fn contains(self, flag: Self) -> bool {
        (self.0 & flag.0) == flag.0
    }

    /** Compute the mutually supported capability set of two peers. */
    pub const fn intersect(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    /** Combine two capability sets. */
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /** Implicit default capability set for peers using a pre-negotiation protocol version. */
    pub const fn default_for_protocol(protocol: u32) -> Self {
        if protocol >= 24 {
            Self::CURRENT
        } else if protocol >= 23 {
            Self::V23_DEFAULT
        } else {
            Self::EMPTY
        }
    }
}

/**
 * Supported on-disk format version window `[min_read, max_read]` and default write
 * version for a single persistent file format.
 *
 * Centralizing version checks guarantees that opening a data directory created by a
 * newer binary always surfaces [`ErrorCode::IncompatibleFormatVersion`] with an
 * actionable upgrade hint instead of a generic corruption error.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatVersionWindow {
    /** Human-readable format name used in diagnostic messages (e.g. `"ContainerStore"`). */
    pub name: &'static str,
    /** Oldest format version this binary can read. */
    pub min_read: u32,
    /** Newest format version this binary can read. */
    pub max_read: u32,
    /** Default format version written for newly created files. */
    pub default_write: u32,
}

impl FormatVersionWindow {
    /** Validate that an on-disk `version` falls inside `[self.min_read, self.max_read]`. */
    pub fn check_read(self, version: u32, context: &str) -> Result<()> {
        if version > self.max_read {
            return Err(Error::new(
                ErrorCode::IncompatibleFormatVersion,
                format!(
                    "{context}: {} format version {version} is newer than this binary's maximum supported version {} (upgrade CoordinatorDB before opening)",
                    self.name, self.max_read
                ),
            ));
        }
        if version < self.min_read {
            return Err(Error::new(
                ErrorCode::IncompatibleFormatVersion,
                format!(
                    "{context}: {} format version {version} is older than this binary's minimum supported version {}",
                    self.name, self.min_read
                ),
            ));
        }
        Ok(())
    }
}

/** On-disk compatibility window for rolling `<db>-head.cdb` / `<db>-data-N.cdb` containers. */
pub const CONTAINER_FORMAT_WINDOW: FormatVersionWindow = FormatVersionWindow {
    name: "ContainerStore",
    min_read: 2,
    max_read: 2,
    default_write: 2,
};

/** On-disk compatibility window for `ColumnStore` `PartMeta` headers. */
pub const PART_META_FORMAT_WINDOW: FormatVersionWindow = FormatVersionWindow {
    name: "ColumnStore PartMeta",
    min_read: 5,
    max_read: 18,
    default_write: 18,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_version_parse_display_and_ordering() {
        let v49 = ClusterVersion::parse_str("0.49").unwrap();
        let v50 = ClusterVersion::parse_str("0.50").unwrap();
        assert_eq!(v49, ClusterVersion::V0_49);
        assert_eq!(v50, ClusterVersion::V0_50);
        assert!(v49 < v50);
        assert_eq!(v50.to_string(), "0.50");
        assert_eq!(ClusterVersion::from_u32(v50.as_u32()), v50);
        assert!(v49.is_supported_by_binary());
        assert!(v50.is_supported_by_binary());
        assert!(!ClusterVersion::new(0, 51).is_supported_by_binary());
        assert_eq!(ClusterVersion::default(), ClusterVersion::V0_49);

        for bad in ["", "0", "0.1.50", "abc.1", "0.xyz", "70000.1"] {
            let err = ClusterVersion::parse_str(bad).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InvalidArgument, "input={bad}");
        }
    }

    #[test]
    fn wire_capabilities_intersect_strips_unknown_future_bits() {
        let future = WireCapabilities::from_bits(WireCapabilities::CURRENT.bits() | (1 << 42));
        let common = future.intersect(WireCapabilities::CURRENT);
        assert_eq!(common, WireCapabilities::CURRENT);
        assert!(common.contains(WireCapabilities::EXECUTION_IDENTITY));
        assert!(common.contains(WireCapabilities::PROTOCOL_NEGOTIATION));
        assert!(common.contains(WireCapabilities::CLUSTER_VERSION_GATE));
        assert!(!WireCapabilities::V23_DEFAULT.contains(WireCapabilities::PROTOCOL_NEGOTIATION));
        assert!(WireCapabilities::V23_DEFAULT.contains(WireCapabilities::EXECUTION_IDENTITY));
    }

    #[test]
    fn format_version_window_rejects_newer_and_older_versions() {
        assert!(
            CONTAINER_FORMAT_WINDOW
                .check_read(2, "system-head.cdb")
                .is_ok()
        );
        let newer = CONTAINER_FORMAT_WINDOW
            .check_read(3, "system-head.cdb")
            .unwrap_err();
        assert_eq!(newer.error_code(), ErrorCode::IncompatibleFormatVersion);
        assert!(newer.message().contains("newer than"));

        let older = CONTAINER_FORMAT_WINDOW
            .check_read(1, "system-head.cdb")
            .unwrap_err();
        assert_eq!(older.error_code(), ErrorCode::IncompatibleFormatVersion);
        assert!(older.message().contains("older than"));
    }
}
