/*!
 * [`PartName`]: the name of a part, as the engine names the parts of an unpartitioned
 * `MergeTree` table: `all_<min block>_<max block>_<level>[_<mutation>]`.
 */

use std::cmp::Reverse;
use std::fmt;

/**
 * The name of a part: the range of block numbers its rows came in with, how many merges
 * deep it is, and which version of its rows it holds. An `INSERT` takes one new block
 * number per part (`all_5_5_0`); a merge of adjacent parts covers their ranges and is one
 * level above the deepest (`all_1_5_1`); a new version of a part's rows, with a new delete
 * mask, takes a number of the same counter (`all_1_5_1_7`). A mutation of 0 is not printed.
 *
 * The table's state is its part directories, so a name says everything about which part
 * replaces which ([`contains`](PartName::contains)), as `MergeTreePartInfo::contains` does
 * in the engine.
 *
 * # Examples
 *
 * ```
 * use coordinator_storage_mergecolumns::PartName;
 *
 * let name = PartName { min_block: 1, max_block: 5, level: 1, mutation: 0 };
 * assert_eq!(name.to_string(), "all_1_5_1");
 * assert_eq!(PartName::from_dir("all_1_5_1"), Some(name));
 * assert_eq!(name.tmp_merge(7), "tmp_merge_all_1_5_1_7");
 * assert_eq!(PartName::from_dir("tmp_merge_all_1_5_1_7"), None);
 * assert_eq!(PartName::tmp_insert(9), "tmp_insert_all_9_9_0");
 * let version = PartName { mutation: 7, ..name };
 * assert_eq!(version.to_string(), "all_1_5_1_7");
 * assert!(version.contains(&name) && !name.contains(&version));
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartName {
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
    /** The part a single new block makes: `all_<block>_<block>_0`. */
    pub fn new_block(block: u64) -> PartName {
        PartName {
            min_block: block,
            max_block: block,
            level: 0,
            mutation: 0,
        }
    }

    /**
     * The name of a directory an `INSERT` writes a part in, `tmp_insert_all_<n>_<n>_0`: `n`
     * is unique in the process, since the part takes its block number only once it is
     * written.
     */
    pub fn tmp_insert(n: u64) -> String {
        format!("tmp_insert_{}", PartName::new_block(n))
    }

    /**
     * The name a part has while a merge writes it: `tmp_merge_<name>_<n>`, `n` unique in
     * the process, since a merge of the same parts may be under way beside it: `OPTIMIZE
     * TABLE` cancels the table's background merges without waiting for one that waits for
     * the table.
     */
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
        let mut fields = dir.strip_prefix("all_")?.split('_');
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
        let name = PartName {
            min_block,
            max_block,
            level,
            mutation,
        };
        // The directory name must be exactly what the part displays as, so a part has one spelling.
        (fields.next().is_none() && min_block <= max_block && name.to_string() == dir)
            .then_some(name)
    }

    /**
     * Whether this part replaces `other`: it covers `other`'s blocks and is at least as
     * merged and as new, part range containment. A part contains itself.
     */
    pub fn contains(&self, other: &PartName) -> bool {
        self.min_block <= other.min_block
            && self.max_block >= other.max_block
            && self.level >= other.level
            && self.mutation >= other.mutation
    }

    /**
     * The key that sorts a table's parts so that a part comes right before the parts it
     * contains: by first block, then the widest, the deepest, and the newest first.
     */
    pub fn cover_order(&self) -> (u64, Reverse<u64>, Reverse<u32>, Reverse<u64>) {
        (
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
            "all_{}_{}_{}",
            self.min_block, self.max_block, self.level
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
            "x_1_1_0",
            "all_1_1_0x",
            "all_1_1_0_01",
            "all_1_1_0_2_3",
        ] {
            assert_eq!(PartName::from_dir(bad), None, "{bad}");
        }
        let max = PartName {
            min_block: u64::MAX,
            max_block: u64::MAX,
            level: u32::MAX,
            mutation: u64::MAX,
        };
        assert_eq!(PartName::from_dir(&max.to_string()), Some(max));
        assert_eq!(PartName::tmp_insert(7), "tmp_insert_all_7_7_0");
        assert_eq!(PartName::from_dir("tmp_mutate_all_1_1_0_2"), None);
    }

    #[test]
    fn a_part_contains_what_it_replaces() {
        let name = |min, max, level, mutation| PartName {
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
