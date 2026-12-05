/*!
 * [`SystemScan`], the rows of one system table for one query, produced object by object
 * so a scan holds one table's rows (its columns, its parts) at a time.
 */

use coordinator_types::{Result, Row};

use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::registry::SystemTableId;
use crate::table::{Need, SystemTable};

/**
 * A scan of one system table: the objects the filter lets through, listed when the scan
 * opens, and their rows, computed one object per [`next_rows`](SystemScan::next_rows).
 *
 * The context is passed to each call rather than held, so the executor can build it
 * from its own borrows on every pull; the listed objects borrow only the statement's
 * schema (`'c`).
 *
 * # Examples
 *
 * ```ignore
 * let mut scan = SystemScan::open(lookup("table_catalog").unwrap(), &ctx, &SystemFilter::all(), Some(&[1]))?;
 * let mut rows = Vec::new();
 * while scan.next_rows(&ctx, &mut rows)? {
 *     for row in rows.drain(..) { /* row[1] is a table name; the other cells are NULL */ }
 * }
 * ```
 */
pub struct SystemScan<'c> {
    /** The table scanned. */
    table: &'static dyn SystemTable,
    /** The columns the query reads. */
    need: Need,
    /** The objects whose rows are left, in order. */
    objects: std::vec::IntoIter<Object<'c>>,
}

impl<'c> SystemScan<'c> {
    /**
     * Open a scan of table `id` over `ctx`, listing the objects `filter` lets through.
     * `projection` names the columns the query reads (positions); `None` reads all.
     *
     * # Errors
     *
     * The catalog's errors.
     */
    pub fn open(
        id: SystemTableId,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
        projection: Option<&[usize]>,
    ) -> Result<SystemScan<'c>> {
        let table = id.table();
        let objects = table.objects(ctx, filter)?;
        Ok(SystemScan {
            table,
            need: Need::new(table.columns(), projection),
            objects: objects.into_iter(),
        })
    }

    /**
     * Append the rows of the next object to `out`, which may be none (a table without
     * parts); `false` once every object has been read.
     *
     * # Errors
     *
     * The errors of [`SystemTable::rows`].
     */
    pub fn next_rows(&mut self, ctx: &dyn SystemContext<'c>, out: &mut Vec<Row>) -> Result<bool> {
        let Some(object) = self.objects.next() else {
            return Ok(false);
        };
        self.table.rows(ctx, &object, &self.need, out)?;
        Ok(true)
    }
}
