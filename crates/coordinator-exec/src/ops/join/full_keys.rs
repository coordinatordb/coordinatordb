/*! A full equijoin which only projects its integer keys. A bitmap holds membership,
 * while repeated build keys retain their multiplicity and all unmatched build rows
 * are emitted in source order. */
use super::*;
use crate::ops::aggregate::for_each_u64;
use crate::ops::parallel::DistinctKeys;

pub(super) fn build<'a>(
    join: &'a Join,
    env: Env<'a>,
    probe: usize,
    build: usize,
    used: &[bool],
) -> Result<Option<Box<dyn BlockCursor + 'a>>> {
    let Some(left) = super::super::block::build(&join.left, env, &[])? else {
        return Ok(None);
    };
    let Some(right) = super::super::block::build(&join.right, env, &[])? else {
        return Ok(None);
    };
    let (Some(ls), Some(rs)) = (left.schema(), right.schema()) else {
        return Ok(None);
    };
    if ls.types()[probe] != DataType::UInt64 || rs.types()[build] != DataType::UInt64 {
        return Ok(None);
    }
    let extend = |types: &[DataType], fill: &[Value]| -> Vec<DataType> {
        types
            .iter()
            .map(|t| {
                if fill.is_empty() {
                    t.clone()
                } else {
                    t.make_nullable()
                }
            })
            .collect()
    };
    let mut types = extend(ls.types(), &join.left_fill);
    types.extend(extend(rs.types(), &join.right_fill));
    let right_register = join.left_width + build;
    Ok(Some(Box::new(FullKeys {
        left,
        right: Some(right),
        probe,
        build,
        right_register,
        read_left: used[probe],
        read_right: used[right_register],
        schema: Arc::new(BlockSchema::new(types)),
        keys: DistinctKeys::new(&[DataType::UInt64]),
        matched: DistinctKeys::new(&[DataType::UInt64]),
        extra: HashMap::new(),
        right_rows: Vec::new(),
        right_pos: 0,
        held: None,
        current: None,
        row: 0,
        key: 0,
        copies: 0,
        present: false,
        probe_done: false,
    })))
}

struct FullKeys<'a> {
    left: Box<dyn BlockCursor + 'a>,
    right: Option<Box<dyn BlockCursor + 'a>>,
    probe: usize,
    build: usize,
    right_register: usize,
    read_left: bool,
    read_right: bool,
    schema: Arc<BlockSchema>,
    keys: DistinctKeys,
    matched: DistinctKeys,
    extra: HashMap<u64, u64>,
    right_rows: Vec<u64>,
    right_pos: usize,
    held: Option<Reservation>,
    current: Option<Block>,
    row: usize,
    key: u64,
    copies: u64,
    present: bool,
    probe_done: bool,
}

impl BlockCursor for FullKeys<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        const ROWS: usize = 8192;
        rt.check_deadline()?;
        let held = self
            .held
            .get_or_insert_with(|| Reservation::batched(rt.memory()));
        if let Some(mut right) = self.right.take() {
            while let Some(block) = right.next_block(rt)? {
                rt.check_deadline()?;
                let before = self.right_rows.capacity();
                self.right_rows.reserve(block.rows());
                held.grow(((self.right_rows.capacity() - before) * size_of::<u64>()) as u64)?;
                for_each_u64(block.column(self.build)?, |_, key| {
                    self.right_rows.push(key);
                    if !self.keys.insert_unsigned(key, held)? {
                        let before = self.extra.capacity();
                        *self.extra.entry(key).or_default() += 1;
                        held.grow(
                            ((self.extra.capacity() - before) * (size_of::<(u64, u64)>() + 1))
                                as u64,
                        )?;
                    }
                    Ok(())
                })?;
            }
        }
        let mut output = Reservation::new(rt.memory());
        let row_bytes = (usize::from(self.read_left) + usize::from(self.read_right)) * 9;
        let capacity = match (rt.memory().limit(), row_bytes) {
            (0, _) | (_, 0) => ROWS,
            (limit, bytes) => (limit.saturating_sub(rt.memory().used()) / bytes as u64 / 2)
                .clamp(1, ROWS as u64) as usize,
        };
        if self.probe_done && self.copies == 0 && self.right_pos == self.right_rows.len() {
            return Ok(None);
        }
        output.grow((capacity * row_bytes) as u64)?;
        let mut values = [Vec::new(), Vec::new()];
        let mut nulls = [Vec::new(), Vec::new()];
        for (side, read) in [self.read_left, self.read_right].into_iter().enumerate() {
            if read {
                values[side].reserve_exact(capacity);
                nulls[side].reserve_exact(capacity);
            }
        }
        let mut rows = 0;
        while rows < capacity {
            if self.copies == 0 {
                if !self.probe_done && self.current.as_ref().is_none_or(|b| self.row == b.rows()) {
                    self.current = self.left.next_block(rt)?;
                    self.row = 0;
                    self.probe_done = self.current.is_none();
                    if self.current.as_ref().is_some_and(Block::is_empty) {
                        continue;
                    }
                }
                if let Some(left) = &self.current {
                    if self.extra.is_empty()
                        && let Some((buffer, selection)) = left.column(self.probe)?.buffer()
                        && let view = buffer.view()
                        && view.nulls.is_none()
                        && let ColumnView::UInt64(keys) = view.values
                    {
                        // A unique build contributes exactly one result per probe, matched or not.
                        let n = (capacity - rows).min(left.rows() - self.row);
                        for row in self.row..self.row + n {
                            let key = keys[selection.source_row(row)];
                            let present = self.keys.contains_unsigned(key);
                            if present {
                                self.matched.insert_unsigned(key, held)?;
                            }
                            if self.read_left {
                                values[0].push(key);
                            }
                            if self.read_right {
                                values[1].push(if present { key } else { 0 });
                                nulls[1].push(u8::from(!present));
                            }
                        }
                        rows += n;
                        self.row += n;
                        if self.read_left {
                            nulls[0].resize(rows, 0);
                        }
                        continue;
                    }
                    self.key = left
                        .column(self.probe)?
                        .as_u64(self.row)
                        .expect("unsigned join key");
                    self.row += 1;
                    self.present = self.keys.contains_unsigned(self.key);
                    self.copies = 1;
                    if self.present {
                        self.matched.insert_unsigned(self.key, held)?;
                        if !self.extra.is_empty() {
                            self.copies += self.extra.get(&self.key).copied().unwrap_or(0);
                        }
                    }
                } else {
                    let start = rows;
                    while rows < capacity && self.right_pos < self.right_rows.len() {
                        let key = self.right_rows[self.right_pos];
                        self.right_pos += 1;
                        if self.right_pos.is_multiple_of(ROWS) {
                            rt.check_deadline()?;
                        }
                        if !self.matched.contains_unsigned(key) {
                            if self.read_right {
                                values[1].push(key);
                            }
                            rows += 1;
                        }
                    }
                    if self.read_left {
                        values[0].resize(rows, 0);
                        nulls[0].resize(rows, 1);
                    }
                    if self.read_right {
                        nulls[1].resize(rows, 0);
                    }
                    if rows == start || self.right_pos == self.right_rows.len() {
                        break;
                    }
                    continue;
                }
            }
            let n = self.copies.min((capacity - rows) as u64) as usize;
            rows += n;
            self.copies -= n as u64;
            for (side, (read, present)) in [
                (self.read_left, !self.probe_done),
                (self.read_right, self.present),
            ]
            .into_iter()
            .enumerate()
            {
                if read {
                    values[side].resize(rows, if present { self.key } else { 0 });
                    nulls[side].resize(rows, u8::from(!present));
                }
            }
        }
        if rows == 0 {
            return Ok(None);
        }
        let mut columns = vec![None; self.schema.len()];
        for (((v, flags), register), read) in values
            .into_iter()
            .zip(nulls)
            .zip([self.probe, self.right_register])
            .zip([self.read_left, self.read_right])
        {
            if read {
                let mut buffer = ColumnBuffer::from_u64(v);
                if self.schema.types()[register].is_nullable() {
                    buffer = buffer.with_numeric_nulls(flags)?;
                }
                columns[register] = Some(Column::new(Arc::new(buffer)));
            }
        }
        let block = Block::new(self.schema.clone(), columns, rows)?;
        let bytes = block.allocated_bytes();
        let reserved = output.bytes();
        if reserved < bytes {
            output.grow(bytes - reserved)?;
        } else {
            output.shrink(reserved - bytes);
        }
        Ok(Some(block.with_reservation(output)))
    }
}
