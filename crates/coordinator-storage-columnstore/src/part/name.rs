/*!
 * [`PartName`]: the name of a part: `<partition_id>_<min block>_<max block>_<level>[_<mutation>]`.
 * For unpartitioned tables (`PARTITION BY` absent or `tuple()`), `partition_id` is `"all"`.
 */

use std::cmp::Reverse;
use std::fmt;

use crate::partition::PartitionId;

/**
 * The name of a part: its partition identifier, the range of block numbers its rows came in
 * with, how many merges deep it is, and which version of its rows it holds. An `INSERT` takes
 * one new block number per part (`all_5_5_0` or `202612_5_5_0`); a merge of adjacent parts in
 * the same partition covers their ranges and is one level above the deepest (`202612_1_5_1`);
 * a new version of a part's rows takes a mutation number from the same counter
 * (`202612_1_5_1_7`). A mutation of 0 is not printed.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartName {
    /** Canonical partition identifier (`PartitionId::All` for unpartitioned tables). */
    pub partition: PartitionId,
    /** The first block number the part covers. */
    pub min_block: u64,
    /** The last block number the part covers. */
    pub max_block: u64,
    /** 0 for a part an `INSERT` wrote, one more than its deepest input for a merge. */
    pub level: u32,
    /** The number of the version of its rows; 0 for rows no later statement changed. */
    pub mutation: u64,
}

impl PartName {
    /** The part a single new block makes in the default `"all"` partition: `all_<block>_<block>_0`. */
    pub fn new_block(block: u64) -> PartName {
        Self::new_partition_block(PartitionId::ALL, block)
    }

    /** The part a single new block makes in `partition`: `<partition>_<block>_<block>_0`. */
    pub fn new_partition_block(partition: PartitionId, block: u64) -> PartName {
        PartName {
            partition,
            min_block: block,
            max_block: block,
            level: 0,
            mutation: 0,
        }
    }

    /** Temporary directory name for an `INSERT` into `"all"`: `tmp_insert_all_<n>_<n>_0`. */
    pub fn tmp_insert(n: u64) -> String {
        Self::tmp_insert_partition(&PartitionId::ALL, n)
    }

    /** Temporary directory name for an `INSERT` into `partition`: `tmp_insert_<pid>_<n>_<n>_0`. */
    pub fn tmp_insert_partition(partition: &PartitionId, n: u64) -> String {
        format!("tmp_insert_{}_{n}_{n}_0", partition.as_str())
    }

    /** Temporary directory name while a merge writes this part: `tmp_merge_<name>_<n>`. */
    pub fn tmp_merge(&self, n: u64) -> String {
        format!("tmp_merge_{self}_{n}")
    }

    /** The name a new version of a part has while a statement writes it. */
    pub fn tmp_mutate(&self) -> String {
        format!("tmp_mutate_{self}")
    }

    /** The name a part has while a cleanup removes its files: `tmp_delete_<name>`. */
    pub fn tmp_delete(&self) -> String {
        format!("tmp_delete_{self}")
    }

    /**
     * The part whose directory is named `dir`, or `None` for any other name: a
     * temporary directory (`tmp_insert_*`, `tmp_merge_*`, `tmp_mutate_*`, `tmp_delete_*`) or
     * a stray entry.
     */
    pub fn from_dir(dir: &str) -> Option<PartName> {
        let mut fields = dir.split('_');
        let partition_str = fields.next()?;
        if !PartitionId::is_valid_canonical(partition_str) {
            return None;
        }
        fn number<T: std::str::FromStr>(field: Option<&str>) -> Option<T> {
            field
                .filter(|f| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()))?
                .parse()
                .ok()
        }
        let min_block = number(fields.next())?;
        let max_block = number(fields.next())?;
        let level = number(fields.next())?;
        let mutation = match fields.next() {
            Some(field) => number(Some(field))?,
            None => 0,
        };
        if fields.next().is_some() || min_block > max_block {
            return None;
        }
        // Validate canonical numeric spelling before interning `partition_str` so malformed
        // directory names never allocate in the global `PartitionId` interner.
        let canonical = if mutation == 0 {
            format!("{partition_str}_{min_block}_{max_block}_{level}")
        } else {
            format!("{partition_str}_{min_block}_{max_block}_{level}_{mutation}")
        };
        if canonical != dir {
            return None;
        }
        Some(PartName {
            partition: PartitionId::from_canonical(partition_str),
            min_block,
            max_block,
            level,
            mutation,
        })
    }

    /**
     * Whether this part replaces `other`: it belongs to the same partition, covers `other`'s
     * blocks, and is at least as merged and as new. A part contains itself.
     */
    pub fn contains(&self, other: &PartName) -> bool {
        self.partition == other.partition
            && self.min_block <= other.min_block
            && self.max_block >= other.max_block
            && self.level >= other.level
            && self.mutation >= other.mutation
    }

    /**
     * The key that sorts a table's parts so that parts of the same partition stay contiguous
     * and each part comes right before the parts it contains: by partition, first block,
     * then widest, deepest, and newest first.
     */
    pub fn cover_order(&self) -> (PartitionId, u64, Reverse<u64>, Reverse<u32>, Reverse<u64>) {
        (
            self.partition,
            self.min_block,
            Reverse(self.max_block),
            Reverse(self.level),
            Reverse(self.mutation),
        )
    }
}

impl fmt::Display for PartName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}_{}_{}_{}",
            self.partition.as_str(),
            self.min_block,
            self.max_block,
            self.level
        )?;
        if self.mutation != 0 {
            write!(f, "_{}", self.mutation)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_canonical_spelling_parses() {
        for bad in [
            "all_1_1",
            "all_1_1_0_0",
            "all_2_1_0",
            "all_01_1_0",
            "all_1_1_-0",
            "all__1_0",
            "_1_1_0",
            "tmp_1_1_0",
            "all_1_1_0x",
            "all_1_1_0_01",
            "all_1_1_0_2_3",
        ] {
            assert_eq!(PartName::from_dir(bad), None, "{bad}");
        }
        let max = PartName {
            partition: PartitionId::ALL,
            min_block: u64::MAX,
            max_block: u64::MAX,
            level: u32::MAX,
            mutation: u64::MAX,
        };
        assert_eq!(PartName::from_dir(&max.to_string()), Some(max));
        let parted = PartName {
            partition: PartitionId::from_canonical("202612"),
            min_block: 1,
            max_block: 5,
            level: 1,
            mutation: 2,
        };
        assert_eq!(parted.to_string(), "202612_1_5_1_2");
        assert_eq!(PartName::from_dir("202612_1_5_1_2"), Some(parted));
        assert_eq!(PartName::tmp_insert(7), "tmp_insert_all_7_7_0");
        assert_eq!(PartName::from_dir("tmp_mutate_all_1_1_0_2"), None);
    }

    #[test]
    fn a_part_contains_what_it_replaces() {
        let name = |min, max, level, mutation| PartName {
            partition: PartitionId::ALL,
            min_block: min,
            max_block: max,
            level,
            mutation,
        };
        let merged = name(1, 5, 1, 0);
        assert!(
            merged.contains(&name(1, 1, 0, 0))
                && merged.contains(&name(5, 5, 0, 0))
                && merged.contains(&merged)
        );
        assert!(!merged.contains(&name(6, 6, 0, 0)), "another block");
        assert!(!merged.contains(&name(1, 1, 0, 2)), "a newer version");
        assert!(!merged.contains(&name(1, 5, 2, 0)), "a deeper merge");
        assert!(name(1, 1, 0, 2).contains(&name(1, 1, 0, 0)));
        let other_part = PartName {
            partition: PartitionId::from_canonical("202612"),
            min_block: 1,
            max_block: 1,
            level: 0,
            mutation: 0,
        };
        assert!(!merged.contains(&other_part), "another partition");
        let mut parts = [
            name(2, 2, 0, 0),
            name(1, 1, 0, 0),
            name(1, 2, 1, 0),
            name(1, 2, 1, 3),
        ];
        parts.sort_by_key(PartName::cover_order);
        assert_eq!(
            parts,
            [
                name(1, 2, 1, 3),
                name(1, 2, 1, 0),
                name(1, 1, 0, 0),
                name(2, 2, 0, 0)
            ]
        );
    }
}
