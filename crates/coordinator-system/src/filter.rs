/*!
 * [`SystemFilter`], the names a query's `WHERE` allows in the key columns of a system
 * table (`database_name`, `table_name`, `object_name`), so the table lists only the objects they name.
 */

/**
 * For each key column the `WHERE` restricts, the names it allows: `database_name = 'd' AND
 * object_name IN ('a', 'b')` allows `d` in `database_name` and `a`, `b` in `object_name`. A column the
 * filter does not restrict allows every name; a restricted column with no names allows
 * none (`object_name = NULL`, or `object_name = 'a' AND object_name = 'b'`).
 *
 * The filter only narrows what a table lists: the planner keeps the whole `WHERE` as the
 * residual, so a name compares as the `WHERE` compares it (bytes, case-sensitive) and
 * the filter needs to be no more than a superset of the rows it passes.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::SystemFilter;
 *
 * let mut filter = SystemFilter::all();
 * filter.restrict(0, [b"main".to_vec(), b"aux".to_vec()]);
 * filter.restrict(0, [b"aux".to_vec()]);
 * assert!(filter.allows(0, b"aux"));
 * assert!(!filter.allows(0, b"main"));
 * assert!(filter.allows(1, b"anything"));
 * assert_eq!(filter.names(0).map(<[_]>::len), Some(1));
 * ```
 */
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemFilter {
    /** The restricted columns' positions and their allowed names, each sorted and unique. */
    keys: Vec<(usize, Vec<Vec<u8>>)>,
}

impl SystemFilter {
    /** A filter that allows every name in every column. */
    pub fn all() -> SystemFilter {
        SystemFilter::default()
    }

    /**
     * Allow in column `column` only the names in `names` that it already allows: the
     * conjunction of two terms on one column keeps the names both allow.
     */
    pub fn restrict(&mut self, column: usize, names: impl IntoIterator<Item = Vec<u8>>) {
        let mut names: Vec<Vec<u8>> = names.into_iter().collect();
        names.sort_unstable();
        names.dedup();
        match self.keys.iter_mut().find(|(c, _)| *c == column) {
            Some((_, allowed)) => allowed.retain(|n| names.binary_search(n).is_ok()),
            None => self.keys.push((column, names)),
        }
    }

    /** The names column `column` allows, sorted; `None` when it allows every name. */
    pub fn names(&self, column: usize) -> Option<&[Vec<u8>]> {
        self.keys
            .iter()
            .find(|(c, _)| *c == column)
            .map(|(_, names)| names.as_slice())
    }

    /** Whether column `column` allows `name`. */
    pub fn allows(&self, column: usize, name: &[u8]) -> bool {
        self.names(column)
            .is_none_or(|names| names.binary_search_by(|n| n.as_slice().cmp(name)).is_ok())
    }
}
