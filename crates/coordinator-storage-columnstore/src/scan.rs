/*!
 * [`PartsCursor`]: a scan of a `ColumnStore` table, part by part, granule by granule,
 * skipping the parts and granules that lie wholly outside the requested key ranges, the
 * granules whose every row is removed, and the removed rows of the others, and reading
 * only the requested columns. [`PartMorsels`] splits one such scan into morsels of whole
 * granules, for threads to read at once.
 */

use std::sync::{Arc, OnceLock};

use coordinator_columns::BlockSchema as ColumnBlockSchema;

use crate::columns::PendingCommand;
use crate::parts::TableShape;

mod addressed;
mod cursor;
mod final_merge;
mod granule;
mod metrics;
mod morsels;
mod pruning;
mod ranked;
mod stages;
#[cfg(test)]
mod tests;
mod text;
mod vector;

pub use addressed::AddressSnapshot;
pub use cursor::PartsCursor;
pub(crate) use final_merge::FinalMergeCursor;
pub(crate) use metrics::PartTracker;
pub use morsels::PartMorsels;
pub use pruning::OwnedRange;
pub(crate) use pruning::{
    GranuleBatches, Pruning, granules_of, may_hold, primary_ranges, row_granule_ranges,
};
pub(crate) use ranked::RankedParts;
pub(crate) use stages::{StageSample, column_bounds};
pub(crate) use text::{TextMorsels, collect_bm25_term_stats};
pub use vector::{VectorMorsels, nearest, nearest_qbit};

/** All readers of a statement use the same immutable column types. */
pub(crate) fn table_block_schema(schema: &ReadSchema) -> Arc<ColumnBlockSchema> {
    schema
        .block_schema
        .get_or_init(|| {
            let types = schema
                .shape
                .def
                .columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>();
            Arc::new(ColumnBlockSchema::new(types))
        })
        .clone()
}

/**
 * What a scan reads a table's parts as: the table as the statement knows it, and the changes of
 * columns the parts are read through. Shared by the morsels of a split scan.
 */
#[derive(Clone)]
pub struct ReadSchema {
    pub(crate) block_schema: OnceLock<Arc<ColumnBlockSchema>>,
    pub null_maps: Arc<[usize]>,
    /** Plain strings whose consumer can reuse values across verified repeating rows. */
    pub lengths: Arc<[usize]>,
    /** The table, as the statement planned over it. */
    pub shape: Arc<TableShape>,
    /** The changes of columns not yet applied to every part, as the statement sees them. */
    pub pending: Arc<Vec<PendingCommand>>,
}
