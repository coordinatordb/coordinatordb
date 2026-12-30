use coordinator_columns::Block;
use coordinator_types::{Result, Row};

use crate::executor::{BlockCursor, RowCursor};
use crate::runtime::Runtime;

pub(crate) struct CheckedCursor<'a> {
    inner: Box<dyn RowCursor + 'a>,
}

impl<'a> CheckedCursor<'a> {
    pub(crate) fn new(inner: Box<dyn RowCursor + 'a>) -> Self {
        Self { inner }
    }
}

impl RowCursor for CheckedCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        rt.check_deadline()?;
        self.inner.next_row(rt)
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        rt.check_deadline()?;
        self.inner.count_rows(rt)
    }
}

pub(crate) struct StatementRoot<'a> {
    /** The statement's real root cursor; every pull is forwarded to it. */
    inner: Box<dyn RowCursor + 'a>,
    /** `false` until the first pull; set on the pull that performs the one-time clear. */
    started: bool,
}

impl<'a> StatementRoot<'a> {
    /**
     * Wrap `inner` (a statement's root cursor) so the per-statement caches are cleared
     * at the start of its drain. Clears nothing yet: the clear runs on the first pull.
     */
    pub(crate) fn new(inner: Box<dyn RowCursor + 'a>) -> StatementRoot<'a> {
        StatementRoot {
            inner,
            started: false,
        }
    }
}

impl RowCursor for StatementRoot<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        if !self.started {
            // New plan IDs must not reuse results cached by the previous statement.
            rt.clear_subquery_cache();
            self.started = true;
        }
        rt.check_deadline()?;
        self.inner.next_row(rt)
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        if !self.started {
            rt.clear_subquery_cache();
            self.started = true;
        }
        rt.check_deadline()?;
        self.inner.count_rows(rt)
    }
}

pub(crate) struct StatementBlockRoot<'a> {
    inner: Box<dyn BlockCursor + 'a>,
    started: bool,
}

impl<'a> StatementBlockRoot<'a> {
    pub(crate) fn new(inner: Box<dyn BlockCursor + 'a>) -> Self {
        Self {
            inner,
            started: false,
        }
    }
}

impl BlockCursor for StatementBlockRoot<'_> {
    fn schema(&self) -> Option<std::sync::Arc<coordinator_columns::BlockSchema>> {
        self.inner.schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        if !self.started {
            rt.clear_subquery_cache();
            self.started = true;
        }
        rt.check_deadline()?;
        self.inner.next_block(rt)
    }

    fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
        if !self.started {
            rt.clear_subquery_cache();
            self.started = true;
        }
        rt.check_deadline()?;
        self.inner.count_rows(rt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::Reservation;
    use crate::runtime::CachedSubquery;
    use coordinator_types::Value;
    use std::cell::Cell;
    use std::rc::Rc;

    /**
     * A leaf cursor whose first pull records, into a shared cell we retain a handle
     * to, whether the subquery cache was already empty at `id 0` — the witness that
     * `StatementRoot` cleared before delegating inward.
     */
    struct SawClearProbe {
        saw_clear: Rc<Cell<Option<bool>>>,
        pulled: bool,
    }

    impl RowCursor for SawClearProbe {
        fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
            if !self.pulled {
                self.pulled = true;
                self.saw_clear.set(Some(rt.cached_subquery(0).is_none()));
            }
            Ok(None)
        }
    }

    #[test]
    fn clears_subquery_cache_before_first_inner_pull() {
        let mut rt = Runtime::new();
        // A stale entry, as if left by a previous statement on the same connection.
        let held = Reservation::new(rt.memory());
        rt.cache_subquery(0, CachedSubquery::Exists(false), held);

        let saw_clear = Rc::new(Cell::new(None));
        let probe = Box::new(SawClearProbe {
            saw_clear: saw_clear.clone(),
            pulled: false,
        });
        let mut root = StatementRoot::new(probe);
        let _ = root.next_row(&mut rt).unwrap();

        assert_eq!(
            saw_clear.get(),
            Some(true),
            "StatementRoot cleared the cache before delegating to the inner cursor"
        );
    }

    /**
     * A cursor that caches a value on its first pull (after the wrapper's clear) and
     * on its second pull asserts the value is still there — proving the clear happens
     * ONLY on the first pull, so values cached mid-statement survive across rows.
     */
    struct CacheThenCheckProbe {
        pulls: usize,
    }

    impl RowCursor for CacheThenCheckProbe {
        fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
            self.pulls += 1;
            if self.pulls == 1 {
                let held = Reservation::new(rt.memory());
                rt.cache_subquery(0, CachedSubquery::Scalar(Value::Int64(42)), held);
                return Ok(Some(vec![Value::Int64(1)]));
            }
            assert!(
                matches!(
                    rt.cached_subquery(0),
                    Some(CachedSubquery::Scalar(Value::Int64(42)))
                ),
                "a value cached after the first-pull clear must survive later pulls"
            );
            Ok(None)
        }
    }

    #[test]
    fn does_not_reclear_on_later_pulls() {
        let mut rt = Runtime::new();
        let mut root = StatementRoot::new(Box::new(CacheThenCheckProbe { pulls: 0 }));
        while root.next_row(&mut rt).unwrap().is_some() {}
    }

    struct CountRowsProbe {
        saw_clear: Rc<Cell<Option<bool>>>,
    }

    impl RowCursor for CountRowsProbe {
        fn next_row(&mut self, _rt: &mut Runtime) -> Result<Option<Row>> {
            Ok(None)
        }

        fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
            self.saw_clear.set(Some(rt.cached_subquery(0).is_none()));
            Ok(3)
        }
    }

    impl BlockCursor for CountRowsProbe {
        fn next_block(&mut self, _rt: &mut Runtime) -> Result<Option<Block>> {
            Ok(None)
        }

        fn count_rows(&mut self, rt: &mut Runtime) -> Result<usize> {
            self.saw_clear.set(Some(rt.cached_subquery(0).is_none()));
            Ok(5)
        }
    }

    #[test]
    fn count_rows_clears_subquery_cache_for_row_and_block_roots() {
        let mut rt = Runtime::new();
        let held = Reservation::new(rt.memory());
        rt.cache_subquery(0, CachedSubquery::Exists(true), held);

        let saw_clear = Rc::new(Cell::new(None));
        let mut root = StatementRoot::new(Box::new(CountRowsProbe {
            saw_clear: saw_clear.clone(),
        }));
        assert_eq!(root.count_rows(&mut rt).unwrap(), 3);
        assert_eq!(saw_clear.get(), Some(true));

        let held = Reservation::new(rt.memory());
        rt.cache_subquery(0, CachedSubquery::Exists(true), held);

        let saw_clear_block = Rc::new(Cell::new(None));
        let mut block_root = StatementBlockRoot::new(Box::new(CountRowsProbe {
            saw_clear: saw_clear_block.clone(),
        }));
        assert_eq!(block_root.count_rows(&mut rt).unwrap(), 5);
        assert_eq!(saw_clear_block.get(), Some(true));
    }
}
