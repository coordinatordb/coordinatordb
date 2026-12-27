/*!
 * [`Version`]: what a `MemoryStore` table holds as of one commit, and [`BlockList`], the list
 * of its blocks, shared in chunks between the versions (see the
 * [crate documentation](crate#versions)).
 */

use std::sync::Arc;

use coordinator_types::{Error, Result};

use crate::block::{Block, BlockRef, BlockSchema};
use crate::mutate::Mutated;
use crate::settings::Settings;

/**
 * The most blocks one chunk of a [`BlockList`] holds. A commit copies the outer list and
 * the chunks it changes, so a commit that appends one block copies `blocks / CHUNK` chunk
 * pointers and one chunk of at most `CHUNK` blocks: about `2·√blocks` at the size that
 * makes both equal, which 1024 is for a million blocks.
 */
const CHUNK: usize = 1024;

/**
 * The blocks of a version, in block order (ascending ids), as chunks of at most
 * [`CHUNK`] blocks, each chunk shared between the versions that hold it unchanged.
 * A change copies the outer chunk pointers and only the chunk it touches
 * (`Arc::make_mut`), keeping inserts bounded by the number of chunks rather than
 * the number of rows. No chunk is empty.
 *
 * # Examples
 *
 * ```ignore
 * let mut list = BlockList::default();
 * list.push(BlockRef::whole(block));
 * let copy = list.clone(); // shares the chunk
 * list.remove(1);          // copies it first
 * assert_eq!((copy.len(), list.len()), (1, 0));
 * ```
 */
#[derive(Debug, Clone, Default)]
pub struct BlockList {
    chunks: Vec<Arc<Vec<BlockRef>>>,
    len: usize,
}

impl BlockList {
    /** The number of blocks. */
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.len
    }

    /** The chunk at `index`, for a cursor that walks the blocks; `None` past the last. */
    pub fn chunk(&self, index: usize) -> Option<&[BlockRef]> {
        self.chunks.get(index).map(|chunk| &chunk[..])
    }

    /** The blocks in order. */
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &BlockRef> {
        self.chunks.iter().flat_map(|chunk| chunk.iter())
    }

    /** The first block. */
    #[cfg(test)]
    pub fn first(&self) -> Option<&BlockRef> {
        self.chunks.first().and_then(|chunk| chunk.first())
    }

    /** The last block. */
    pub fn last(&self) -> Option<&BlockRef> {
        self.chunks.last().and_then(|chunk| chunk.last())
    }

    /** Append `block`, whose id is above every id in the list. */
    pub fn push(&mut self, block: BlockRef) {
        debug_assert!(
            self.last().is_none_or(|last| last.id() < block.id()),
            "block ids ascend"
        );
        match self.chunks.last_mut() {
            Some(chunk) if chunk.len() < CHUNK => Arc::make_mut(chunk).push(block),
            _ => self.chunks.push(Arc::new(vec![block])),
        }
        self.len += 1;
    }

    /** Where the block `id` is: its chunk and its index in it. A binary search on both. */
    fn locate(&self, id: u64) -> Option<(usize, usize)> {
        let chunk = self
            .chunks
            .partition_point(|c| c.last().is_some_and(|last| last.id() < id));
        let index = self
            .chunks
            .get(chunk)?
            .binary_search_by_key(&id, BlockRef::id)
            .ok()?;
        Some((chunk, index))
    }

    /** The block `id`. */
    pub fn get(&self, id: u64) -> Option<&BlockRef> {
        let (chunk, index) = self.locate(id)?;
        Some(&self.chunks[chunk][index])
    }

    /** Put `block` in the place of the block of its id, which the list holds. */
    pub fn replace(&mut self, block: BlockRef) {
        if let Some((chunk, index)) = self.locate(block.id()) {
            Arc::make_mut(&mut self.chunks[chunk])[index] = block;
        }
    }

    /** Remove the block `id`, returning it. */
    pub fn remove(&mut self, id: u64) -> Option<BlockRef> {
        let (chunk, index) = self.locate(id)?;
        let removed = Arc::make_mut(&mut self.chunks[chunk]).remove(index);
        if self.chunks[chunk].is_empty() {
            self.chunks.remove(chunk);
        }
        self.len -= 1;
        Some(removed)
    }

    /** Remove the first `count` blocks (all of them when there are fewer). */
    pub fn remove_front(&mut self, count: usize) {
        let mut rest = count.min(self.len);
        self.len -= rest;
        let whole = self.chunks.iter().take_while(|chunk| {
            let take = chunk.len() <= rest;
            if take {
                rest -= chunk.len();
            }
            take
        });
        let whole = whole.count();
        self.chunks.drain(..whole);
        if rest > 0 {
            Arc::make_mut(&mut self.chunks[0]).drain(..rest);
        }
    }
}

/**
 * What a table holds after a published statement: its blocks and their counts.
 * Cloned cheaply: the clone shares the
 * chunks of blocks.
 */
#[derive(Debug, Clone)]
pub struct Version {
    pub blocks: BlockList,
    /** The rows in place: the blocks' rows less those removed. */
    pub rows: u64,
    /** The bytes of the blocks, removed rows included until a block is rewritten. */
    pub bytes: u64,
    /** The id the next new block takes. */
    pub next_block: u64,
    /** How many blocks are [sparse](BlockRef::sparse): those compaction rewrites. */
    pub sparse: u64,
}

impl Default for Version {
    fn default() -> Version {
        Version {
            blocks: BlockList::default(),
            rows: 0,
            bytes: 0,
            next_block: 1,
            sparse: 0,
        }
    }
}

/**
 * The physical difference between two published versions. Every block is complete: recovery
 * never evaluates SQL and never combines a replacement with an earlier deletion mask.
 */
#[derive(Debug, Clone)]
pub struct VersionChange {
    pub adds: Vec<BlockRef>,
    pub replacements: Vec<BlockRef>,
    pub removals: Vec<u64>,
    pub next_block: u64,
}

impl VersionChange {
    /** A delta against `base`, initially with no changed blocks. */
    pub fn new(base: &Version) -> VersionChange {
        VersionChange {
            adds: Vec::new(),
            replacements: Vec::new(),
            removals: Vec::new(),
            next_block: base.next_block,
        }
    }

    /** Whether applying this delta would leave the version unchanged. */
    pub fn is_empty(&self) -> bool {
        self.adds.is_empty() && self.replacements.is_empty() && self.removals.is_empty()
    }

    /**
     * Apply the delta to `base`, rejecting a record that does not describe one valid next
     * version. Counts change only by the blocks in the record, so replay stays linear.
     *
     * # Errors
     *
     * `FORMAT_ERROR` for conflicting block IDs, missing replacements, invalid `next_block`,
     * inconsistent masks, or counts that overflow.
     */
    pub fn apply(&self, base: &Version) -> Result<Version> {
        use std::collections::BTreeSet;

        let mut ids = BTreeSet::new();
        for block in self.adds.iter().chain(&self.replacements) {
            if !ids.insert(block.id()) {
                return Err(Error::format(format!(
                    "Memory delta names block {} more than once",
                    block.id()
                )));
            }
            validate_block(block)?;
        }
        for &id in &self.removals {
            if !ids.insert(id) {
                return Err(Error::format(format!(
                    "Memory delta names block {id} more than once"
                )));
            }
        }
        if self
            .adds
            .windows(2)
            .any(|pair| pair[0].id() >= pair[1].id())
        {
            return Err(Error::format("Memory delta additions are not ordered"));
        }
        if self.next_block < base.next_block
            || (self.adds.is_empty() && self.next_block != base.next_block)
        {
            return Err(Error::format("Memory delta moves next_block backwards"));
        }
        let add = |version: &mut Version, block: &BlockRef| -> Result<()> {
            version.rows = version
                .rows
                .checked_add(block.live())
                .ok_or_else(|| Error::format("Memory row count overflows"))?;
            version.bytes = version
                .bytes
                .checked_add(block.block.bytes)
                .ok_or_else(|| Error::format("Memory byte count overflows"))?;
            version.sparse = version
                .sparse
                .checked_add(u64::from(block.sparse()))
                .ok_or_else(|| Error::format("Memory sparse count overflows"))?;
            Ok(())
        };
        let subtract = |version: &mut Version, block: &BlockRef| -> Result<()> {
            version.rows = version
                .rows
                .checked_sub(block.live())
                .ok_or_else(|| Error::format("Memory row count underflows"))?;
            version.bytes = version
                .bytes
                .checked_sub(block.block.bytes)
                .ok_or_else(|| Error::format("Memory byte count underflows"))?;
            version.sparse = version
                .sparse
                .checked_sub(u64::from(block.sparse()))
                .ok_or_else(|| Error::format("Memory sparse count underflows"))?;
            Ok(())
        };
        let mut version = base.clone();
        let mut next_block = base.next_block;
        for block in &self.adds {
            if block.id() != next_block {
                return Err(Error::format(format!(
                    "Memory delta adds block {} outside the allocated IDs",
                    block.id()
                )));
            }
            next_block = next_block
                .checked_add(1)
                .ok_or_else(|| Error::format("Memory next_block overflows"))?;
            add(&mut version, block)?;
            version.blocks.push(block.clone());
        }
        if next_block != self.next_block {
            return Err(Error::format(
                "Memory delta has a gap in allocated block IDs",
            ));
        }
        for block in &self.replacements {
            let old = version.blocks.get(block.id()).cloned().ok_or_else(|| {
                Error::format(format!(
                    "Memory delta replaces missing block {}",
                    block.id()
                ))
            })?;
            subtract(&mut version, &old)?;
            add(&mut version, block)?;
            version.blocks.replace(block.clone());
        }
        for &id in &self.removals {
            let old = version
                .blocks
                .remove(id)
                .ok_or_else(|| Error::format(format!("Memory delta removes missing block {id}")))?;
            subtract(&mut version, &old)?;
        }
        version.next_block = self.next_block;
        Ok(version)
    }
}

/** Check the physical invariants of a complete block read from a journal. */
fn validate_block(block: &BlockRef) -> Result<()> {
    let mut names = std::collections::BTreeSet::new();
    if !block
        .block
        .schema
        .names
        .iter()
        .all(|name| names.insert(name))
    {
        return Err(Error::format(format!(
            "Memory block {} has duplicate column names",
            block.id()
        )));
    }
    let deleted = block.removed.as_ref().map_or(0, |mask| mask.len());
    if deleted != block.deleted || block.deleted >= block.block.rows {
        return Err(Error::format(format!(
            "Memory block {} has an inconsistent deletion mask",
            block.id()
        )));
    }
    if block
        .removed
        .as_ref()
        .and_then(|mask| mask.max())
        .is_some_and(|row| row >= block.block.rows)
    {
        return Err(Error::format(format!(
            "Memory block {} removes a row past its end",
            block.id()
        )));
    }
    if block.block.schema.types.len() != block.block.columns.len()
        || block.block.schema.names.len() != block.block.columns.len()
        || block
            .block
            .columns
            .iter()
            .zip(&block.block.schema.types)
            .any(|(column, ty)| column.data_type() != ty || column.len() as u64 != block.block.rows)
    {
        return Err(Error::format(format!(
            "Memory block {} has inconsistent columns",
            block.id()
        )));
    }
    Ok(())
}

/** What [`Version::cap`] dropped. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Dropped {
    pub blocks: usize,
    pub rows: u64,
    pub bytes: u64,
}

impl Version {
    /** Recalculate every derived count from the physical blocks. */
    pub fn recount(&mut self) -> Result<()> {
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let mut sparse = 0u64;
        for block in self.blocks.iter() {
            validate_block(block)?;
            rows = rows
                .checked_add(block.live())
                .ok_or_else(|| Error::format("Memory row count overflows"))?;
            bytes = bytes
                .checked_add(block.block.bytes)
                .ok_or_else(|| Error::format("Memory byte count overflows"))?;
            sparse = sparse
                .checked_add(u64::from(block.sparse()))
                .ok_or_else(|| Error::format("Memory sparse count overflows"))?;
        }
        self.rows = rows;
        self.bytes = bytes;
        self.sparse = sparse;
        Ok(())
    }

    /** Append the block of `columns`' rows, under the next id. */
    pub fn append(
        &mut self,
        schema: Arc<BlockSchema>,
        columns: Vec<coordinator_columns::ColumnBuffer>,
    ) {
        let block = Block::new(self.next_block, schema, columns);
        self.next_block += 1;
        self.rows += block.rows;
        self.bytes += block.bytes;
        self.blocks.push(BlockRef::whole(block));
    }

    /**
     * Put what a mutation made of a block in the block's place, when the version still
     * [holds](Version::holds) the block as the mutation read it: the caps of an `INSERT` may have
     * dropped it since. A block left with no row leaves the list; one left sparse counts so.
     */
    pub fn apply_mutated(&mut self, mutated: Mutated) {
        let Mutated {
            old,
            block,
            mut removed,
        } = mutated;
        if !self.holds(&old) {
            return;
        }
        let deleted = removed.len();
        self.rows -= old.live();
        self.sparse -= u64::from(old.sparse());
        self.bytes -= old.block.bytes;
        let block = block.map_or_else(|| Arc::clone(&old.block), Arc::new);
        if deleted >= block.rows {
            self.blocks.remove(old.id());
            return;
        }
        removed.optimize();
        let mask = (deleted > 0).then(|| Arc::new(removed));
        let new = BlockRef {
            block,
            removed: mask,
            deleted,
        };
        self.rows += new.live();
        self.bytes += new.block.bytes;
        self.sparse += u64::from(new.sparse());
        self.blocks.replace(new);
    }

    /**
     * Drop the oldest blocks while the table is past a cap of `settings`, as the engine's
     * `MemorySink::onFinish` and `StorageMemory::alter` do: one block at a time from the
     * front, stopping before a drop that would leave the table below a lower bound, and
     * at the first block whose id is `keep_from` or above (the blocks the committing
     * statement added; `u64::MAX` keeps none of them back).
     */
    pub fn cap(&mut self, settings: &Settings, keep_from: u64) -> Dropped {
        let mut dropped = Dropped::default();
        let (mut rows, mut bytes) = (self.rows, self.bytes);
        for block in self.blocks.iter() {
            if block.id() >= keep_from || !settings.over(rows, bytes) {
                break;
            }
            let (r, b) = (block.live(), block.block.bytes);
            if settings.under(rows - r, bytes - b) {
                break;
            }
            rows -= r;
            bytes -= b;
            dropped.blocks += 1;
            dropped.rows += r;
            dropped.bytes += b;
            self.sparse -= u64::from(block.sparse());
        }
        self.blocks.remove_front(dropped.blocks);
        self.rows = rows;
        self.bytes = bytes;
        dropped
    }

    /**
     * Whether the version holds `block` as it is: the same block, with the same removed
     * rows (the very mask, not an equal one: a version changes a block's mask only by
     * replacing it).
     */
    pub fn holds(&self, block: &BlockRef) -> bool {
        self.blocks.get(block.id()).is_some_and(|now| {
            Arc::ptr_eq(&now.block, &block.block)
                && match (&now.removed, &block.removed) {
                    (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                    (None, None) => true,
                    _ => false,
                }
        })
    }

    /**
     * Put `block`, the rewrite of `old` without its removed rows, in the place of `old`,
     * which the version [holds](Version::holds) as it is.
     */
    pub fn replace_rewritten(&mut self, old: &BlockRef, block: Block) {
        debug_assert!(self.holds(old), "the block replaced is the one rewritten");
        self.bytes = self.bytes - old.block.bytes + block.bytes;
        self.sparse -= u64::from(old.sparse());
        self.blocks.replace(BlockRef::whole(block));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_columns::ColumnBuffer;
    use coordinator_types::{DataType, Value};
    use roaring::RoaringTreemap;

    fn schema() -> Arc<BlockSchema> {
        Arc::new(BlockSchema {
            names: vec!["a".to_string()],
            types: vec![DataType::UInt32],
        })
    }

    fn rows(n: u64) -> Vec<ColumnBuffer> {
        let mut column = ColumnBuffer::new(&DataType::UInt32);
        for i in 0..n {
            column.push(Value::UInt64(i)).unwrap();
        }
        vec![column]
    }

    fn ids(list: &BlockList) -> Vec<u64> {
        list.iter().map(BlockRef::id).collect()
    }

    #[test]
    fn block_lists_share_their_chunks_until_changed() {
        let mut v = Version::default();
        for _ in 0..(CHUNK * 2 + 5) {
            v.append(schema(), rows(1));
        }
        assert_eq!(v.blocks.len(), CHUNK * 2 + 5);
        let before = v.clone();
        // Removing in the middle and at the front copies only what it touches.
        v.blocks.remove(CHUNK as u64 + 1);
        v.blocks.remove_front(CHUNK + 3);
        assert_eq!(v.blocks.first().map(BlockRef::id), Some(CHUNK as u64 + 5));
        assert_eq!(v.blocks.len(), CHUNK + 1);
        assert_eq!(before.blocks.len(), CHUNK * 2 + 5);
        assert!(Arc::ptr_eq(
            &before.blocks.chunks[2],
            v.blocks.chunks.last().unwrap()
        ));
        assert!(v.blocks.get(CHUNK as u64 + 4).is_none());
        assert_eq!(
            v.blocks.get(2 * CHUNK as u64 + 5).map(BlockRef::id),
            Some(2 * CHUNK as u64 + 5)
        );
        let mut all = before.blocks.clone();
        all.remove_front(usize::MAX);
        assert_eq!((all.len(), all.first().is_none()), (0, true));
    }

    #[test]
    fn removals_mask_rows_and_drop_empty_blocks() {
        let mut v = Version::default();
        v.append(schema(), rows(4));
        v.append(schema(), rows(2));
        let remove = |v: &mut Version, id: u64, removed: &[u64]| {
            let old = v.blocks.get(id).unwrap().clone();
            let removed: RoaringTreemap = removed.iter().copied().collect();
            v.apply_mutated(Mutated {
                old,
                block: None,
                removed,
            });
        };
        remove(&mut v, 1, &[0, 1]);
        remove(&mut v, 2, &[0, 1]);
        assert_eq!(ids(&v.blocks), vec![1]);
        assert_eq!((v.rows, v.sparse), (2, 1));
        // A mutation hands over every row removed so far.
        remove(&mut v, 1, &[0, 1, 2]);
        assert_eq!(v.rows, 1);
        let old = v.blocks.first().unwrap().clone();
        let rewritten = old.block.without(old.removed.as_deref().unwrap()).unwrap();
        v.replace_rewritten(&old, rewritten);
        assert_eq!(
            (v.rows, v.sparse, v.blocks.first().unwrap().block.rows),
            (1, 0, 1)
        );
        assert_eq!(v.bytes, v.blocks.first().unwrap().block.bytes);
    }

    #[test]
    fn the_caps_drop_the_oldest_blocks_as_reference() {
        // The engine's byte cap example: min 4096, max 16384.
        let s = Settings {
            min_bytes: 4096,
            max_bytes: 16384,
            ..Settings::default()
        };
        let mut v = Version::default();
        let insert = |v: &mut Version, n| {
            let keep = v.next_block;
            v.append(schema(), rows(n));
            v.cap(&s, keep);
            (v.bytes, v.rows)
        };
        assert_eq!(insert(&mut v, 1600), (8192, 1600));
        assert_eq!(insert(&mut v, 100), (9216, 1700));
        assert_eq!(insert(&mut v, 1000), (9216, 1100));
        assert_eq!(insert(&mut v, 10000), (65536, 10000));
        // The engine's row cap example: min 4000, max 10000.
        let s = Settings {
            min_rows: 4000,
            max_rows: 10000,
            ..Settings::default()
        };
        let mut v = Version::default();
        let insert = |v: &mut Version, n| {
            let keep = v.next_block;
            v.append(schema(), rows(n));
            v.cap(&s, keep);
            (v.bytes, v.rows)
        };
        assert_eq!(insert(&mut v, 1600).1, 1600);
        assert_eq!(insert(&mut v, 100).1, 1700);
        assert_eq!(insert(&mut v, 1000).1, 2700);
        assert_eq!(insert(&mut v, 10000), (65536, 10000));
        // An ALTER keeps nothing back: the newest block goes too when the cap says so.
        let tight = Settings {
            max_rows: 5000,
            ..Settings::default()
        };
        assert_eq!(
            v.cap(&tight, u64::MAX),
            Dropped {
                blocks: 1,
                rows: 10000,
                bytes: 65536
            }
        );
        assert_eq!((v.rows, v.bytes, v.blocks.len()), (0, 0, 0));
    }

    #[test]
    fn checked_deltas_preserve_counts_and_reject_invalid_blocks() {
        let base = Version::default();
        let added = VersionChange {
            adds: vec![BlockRef::whole(Block::new(1, schema(), rows(2)))],
            replacements: Vec::new(),
            removals: Vec::new(),
            next_block: 2,
        };
        let version = added.apply(&base).unwrap();
        assert_eq!((version.rows, version.next_block), (2, 2));
        let missing = VersionChange {
            adds: Vec::new(),
            replacements: Vec::new(),
            removals: vec![9],
            next_block: 2,
        };
        assert_eq!(
            missing.apply(&version).unwrap_err().error_code(),
            coordinator_types::ErrorCode::FormatError
        );
        let duplicate = VersionChange {
            adds: added.adds.clone(),
            replacements: Vec::new(),
            removals: vec![1],
            next_block: 2,
        };
        assert!(duplicate.apply(&base).is_err());
        let backwards = VersionChange {
            adds: Vec::new(),
            replacements: Vec::new(),
            removals: Vec::new(),
            next_block: 0,
        };
        assert!(backwards.apply(&version).is_err());
    }
}
