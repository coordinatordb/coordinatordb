/*!
 * What a table's column is in one part. A part holds the columns the table had when it was
 * written, under the names and types they had, as a `MergeTree` part of the engine does; a change
 * of a table's columns reaches a part only when a mutation does, and until then a reader sees the
 * table's columns through the commands not yet applied:
 *
 * * [`locate`] walks those commands back from the name the table has to the name the part has;
 * * a column found with another type is cast ([`Caster`]);
 * * a column not found reads as its `DEFAULT`, a value or an expression over the row, or else as
 *   its type's default.
 *
 * [`PartColumns`] is that answer for the columns one reader asks of one part: it opens only what
 * the part must supply (a missing column's expression may need others), and a part written since
 * the last `ALTER TABLE` costs nothing here: every column is found at its first look, and nothing
 * is cast or computed.
 */

use std::sync::{Arc, OnceLock};

use coordinator_catalog::TableDef;
use coordinator_columns::ColumnBuffer;
use coordinator_files::FileStore;
use coordinator_storage::{ColumnCommand, ComputedColumn, FillCompilerSlot, RowExpr};
use coordinator_types::{
    CastMode, Caster, DataType, Error, Result, Value, split_nested_name, truth,
};

use crate::part::PartName;
use crate::part::meta::PartMeta;
use crate::part::reader::{ColumnReader, PartReader};

/** A change of columns not yet applied to every part: the number of its mutation, and itself. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingCommand {
    /** The number of its mutation. */
    pub version: u64,
    /** The change. */
    pub command: ColumnCommand,
}

/**
 * The number a part's rows are as of: its mutation, or the block
 * it was first written in. A mutation of a greater number has yet to reach it.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(data_version(PartName::new_block(4)), 4);
 * assert_eq!(data_version(PartName { min_block: 1, max_block: 1, level: 0, mutation: 7 }), 7);
 * ```
 */
pub fn data_version(name: PartName) -> u64 {
    if name.mutation > 0 {
        name.mutation
    } else {
        name.min_block
    }
}

/**
 * The index among the part's columns of what the table's column `name` is in the part, as of the
 * commands `pending` numbered above `version` and below `upto`; `None` when the part does not
 * have it. `hint` is where it probably is ([`PartMeta::find_column`]).
 *
 * The commands are walked newest first, from the name the table has now back to the one the part
 * was written with. Chained and swapped renames are followed all the way back to the part's
 * original column name. If the full walk does not match (for example, when a merge already
 * rewrote the part under a newer name while keeping an older `data_version`), the deepest
 * matching post-merge name is used unless an earlier `DROP` or `RENAME` proves that stored name
 * belonged to a different pre-alter column. A `DROP` of the tracked name means the current column
 * was added later and is absent from the part.
 */
pub fn locate(
    meta: &PartMeta,
    name: &str,
    pending: &[PendingCommand],
    version: u64,
    upto: u64,
    hint: usize,
) -> Option<usize> {
    let mut current = name;
    let mut fallback: Option<(&str, usize)> = None;
    for pending in pending
        .iter()
        .rev()
        .filter(|p| p.version > version && p.version < upto)
    {
        match &pending.command {
            ColumnCommand::Rename { from, to } => {
                if fallback.is_some_and(|(fb_name, _)| fb_name == from) {
                    // An earlier rename moved this name away, so a column of that name in `meta`
                    // belongs to the pre-rename column rather than a post-merge rewrite.
                    fallback = None;
                }
                if current == to {
                    if let Some(idx) = meta.find_column(current, hint) {
                        fallback = Some((current, idx));
                    }
                    current = from;
                }
            }
            ColumnCommand::Drop(dropped) => {
                if fallback.is_some_and(|(fb_name, _)| fb_name == dropped) {
                    fallback = None;
                }
                if current == dropped {
                    return None;
                }
            }
            _ => {}
        }
    }
    meta.find_column(current, hint)
        .or_else(|| fallback.map(|(_, idx)| idx))
}

/**
 * The computed columns of one definition, compiled when a part first needs one: the compiler is
 * the connection layer's ([`FillCompilerSlot`]), and most tables never need it.
 */
#[derive(Default)]
pub struct Fills {
    compiled: OnceLock<std::result::Result<Arc<Vec<ComputedColumn>>, Error>>,
}

impl Fills {
    /**
     * The computed columns of `def`, in the order they compute.
     *
     * # Errors
     *
     * The errors of [`FillCompilerSlot::computed_columns`].
     */
    pub fn get(&self, files: &dyn FileStore, def: &TableDef) -> Result<Arc<Vec<ComputedColumn>>> {
        self.compiled
            .get_or_init(|| {
                files
                    .caches()
                    .get::<FillCompilerSlot>()
                    .computed_columns(def)
                    .map(Arc::new)
            })
            .clone()
    }
}

/** What a reader reads a part through: the table's columns as of the commands not yet applied. */
pub struct ColumnView<'a> {
    /** The definition whose columns are asked for. */
    pub def: &'a TableDef,
    /** Its computed columns. */
    pub fills: &'a Fills,
    /** The changes of columns not yet applied to every part, oldest first. */
    pub pending: &'a [PendingCommand],
    /** The commands numbered from this on do not count: those newer than a mutation's own. */
    pub upto: u64,
}

/** One column read from a part's files. */
pub struct StoredColumn<'f> {
    /** The column's position in the table's rows. */
    pub position: usize,
    /** Its files. */
    pub reader: ColumnReader<'f>,
    /** The conversion to the table's type, when the part holds another. */
    pub cast: Option<Caster>,
}

/**
 * The columns one reader asks of one part: those the part holds, those that read as one value,
 * and those computed over the row, in the order they compute.
 *
 * # Examples
 *
 * ```ignore
 * let view = ColumnView { def: &table, fills: &fills, pending: &pending, upto: u64::MAX };
 * let columns = PartColumns::open(files, &reader, &view, part_name, &[0, 2])?;
 * ```
 */
pub struct PartColumns<'f> {
    /** The columns read from the part's files. */
    pub stored: Vec<StoredColumn<'f>>,
    /** The columns the part lacks whose every row reads as one value. */
    pub constants: Vec<(usize, Value)>,
    /** The columns the part lacks whose value is computed from the row. */
    pub computed: Vec<(usize, Arc<dyn RowExpr>)>,
}

/** A newly added flattened Nested member shares the stored sibling's array length. */
struct NestedDefault {
    reads: [usize; 1],
    element: Value,
}
impl RowExpr for NestedDefault {
    fn is_deterministic(&self) -> bool {
        true
    }

    fn eval(&self, row: &[Value]) -> Result<Value> {
        let Value::Array(sibling) = &row[self.reads[0]] else {
            return Err(Error::format("Nested sibling is not an array"));
        };
        Ok(Value::Array(
            vec![self.element.clone(); sibling.len()].into(),
        ))
    }
    fn holds(&self, row: &[Value]) -> Result<bool> {
        Ok(truth(&self.eval(row)?) == Some(true))
    }
    fn reads(&self) -> &[usize] {
        &self.reads
    }
}

impl<'f> PartColumns<'f> {
    /**
     * What it takes to read the columns at `want` (positions in `view.def`) of the part `reader`
     * reads, named `name`. A computed column's dependencies join what is read, whether or not
     * the caller asked for them.
     *
     * # Errors
     *
     * * `CANNOT_CONVERT_TYPE`, `ILLEGAL_TYPE_OF_ARGUMENT` - the part's type does not convert to
     *   the table's ([`Caster::new`]), which `ALTER TABLE` refused already for a type it changed.
     * * The errors of compiling the computed columns and of opening the part's files.
     */
    pub fn open(
        files: &dyn FileStore,
        reader: &PartReader<'f>,
        view: &ColumnView<'_>,
        name: PartName,
        want: &[usize],
    ) -> Result<Self> {
        let mut opening = Opening {
            files,
            reader,
            view,
            version: data_version(name),
            done: vec![false; view.def.columns.len()],
            fills: None,
            columns: PartColumns {
                stored: Vec::with_capacity(want.len()),
                constants: Vec::new(),
                computed: Vec::new(),
            },
        };
        for &position in want {
            opening.resolve(position)?;
        }
        Ok(opening.columns)
    }

    /**
     * Compute into `row`, whose stored columns are filled, the columns the part lacks.
     *
     * # Errors
     *
     * The errors of evaluating a computed column.
     */
    #[inline]
    pub fn fill_row(&self, row: &mut [Value]) -> Result<()> {
        for (position, value) in &self.constants {
            row[*position] = value.clone();
        }
        for (position, expr) in &self.computed {
            row[*position] = expr.eval(row)?;
        }
        Ok(())
    }
}

/** A [`PartColumns`] being put together. */
struct Opening<'o, 'r> {
    files: &'o dyn FileStore,
    reader: &'o PartReader<'r>,
    view: &'o ColumnView<'o>,
    /** The part's data version. */
    version: u64,
    /** The positions already resolved. */
    done: Vec<bool>,
    /** The computed columns, once a column needed one. */
    fills: Option<Arc<Vec<ComputedColumn>>>,
    columns: PartColumns<'r>,
}

impl Opening<'_, '_> {
    /**
     * Add the column at `position` and, first, what it depends on. Dependencies form no cycle:
     * the binder refuses one.
     */
    fn resolve(&mut self, position: usize) -> Result<()> {
        if std::mem::replace(&mut self.done[position], true) {
            return Ok(());
        }
        let column = &self.view.def.columns[position];
        let meta = self.reader.meta();
        let found = if column.is_virtual_generated() {
            None
        } else {
            // A part written since the last change of columns holds them in the table's order.
            let hint = (0..position)
                .filter(|&c| self.view.def.stores_column(c))
                .count();
            locate(
                meta,
                &column.name,
                self.view.pending,
                self.version,
                self.view.upto,
                hint,
            )
        };
        if let Some(index) = found {
            if meta.columns[index].expired {
                self.columns
                    .constants
                    .push((position, column.data_type.default_value()));
                return Ok(());
            }
            let reader = self.reader.column(index)?;
            let cast = if meta.columns[index].ty == column.data_type {
                None
            } else {
                Some(Caster::new(
                    &meta.columns[index].ty,
                    &column.data_type,
                    CastMode::Cast,
                )?)
            };
            self.columns.stored.push(StoredColumn {
                position,
                reader,
                cast,
            });
            return Ok(());
        }
        if !column.has_computed_default() && column.generated.is_none() {
            if column.default.is_none()
                && let DataType::Array(element) = &column.data_type
                && let Some((group, _)) = split_nested_name(&column.name)
                && let Some(sibling) =
                    self.view
                        .def
                        .columns
                        .iter()
                        .enumerate()
                        .find_map(|(index, other)| {
                            (index != position
                                && !other.is_virtual_generated()
                                && matches!(other.data_type, DataType::Array(_))
                                && split_nested_name(&other.name)
                                    .is_some_and(|(name, _)| name == group)
                                && locate(
                                    meta,
                                    &other.name,
                                    self.view.pending,
                                    self.version,
                                    self.view.upto,
                                    index,
                                )
                                .is_some())
                            .then_some(index)
                        })
            {
                let element = element.default_value();
                self.resolve(sibling)?;
                self.columns.computed.push((
                    position,
                    Arc::new(NestedDefault {
                        reads: [sibling],
                        element,
                    }),
                ));
                return Ok(());
            }
            self.columns
                .constants
                .push((position, column.missing_value()));
            return Ok(());
        }
        if self.fills.is_none() {
            self.fills = Some(self.view.fills.get(self.files, self.view.def)?);
        }
        let fills = Arc::clone(self.fills.as_ref().expect("set above"));
        let Some(fill) = fills.iter().find(|fill| fill.position == position) else {
            self.columns
                .constants
                .push((position, column.missing_value()));
            return Ok(());
        };
        for &dependency in fill.expr.reads() {
            self.resolve(dependency)?;
        }
        self.columns
            .computed
            .push((position, Arc::clone(&fill.expr)));
        Ok(())
    }
}

/**
 * Read granule `granule` of `column` into `out`, of the table's type, reusing the column's bytes
 * when the part holds the same type.
 *
 * # Errors
 *
 * The errors of reading the granule and of the cast.
 */
pub fn read_into(
    column: &mut StoredColumn<'_>,
    granule: u64,
    out: &mut ColumnBuffer,
    scratch: &mut Vec<Value>,
) -> Result<()> {
    let Some(cast) = &column.cast else {
        return column.reader.read_granule_into(granule, out);
    };
    scratch.clear();
    column.reader.read_granule(granule, scratch)?;
    for value in scratch.drain(..) {
        out.push(cast.cast(value)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::part::meta::ColumnMeta;
    use coordinator_types::DataType;

    fn meta(columns: &[&str]) -> PartMeta {
        let column = |name: &&str| ColumnMeta {
            name: (*name).to_string(),
            ty: DataType::Int64,
            expired: false,
            marks_bytes: 0,
            bounds: None,
            bound_rows: None,
            string_cycle: Vec::new(),
            string_marks: Vec::new(),
            streams: Vec::new(),
        };
        PartMeta {
            rows: 0,
            key_stats: Default::default(),
            granularity: 8192,
            granule_ends: None,
            granules: 0,
            deleted: 0,
            bytes: 0,
            modified: 0,
            patch_bytes: 0,
            indexes: Vec::new(),
            key_columns: Vec::new(),
            primary_len: 0,
            primary_bytes: 0,
            primary_pages: Vec::new(),
            columns: columns.iter().map(column).collect(),
            ttl: Default::default(),
            partition: Default::default(),
            min_key: Vec::new(),
            max_key: Vec::new(),
        }
    }

    fn rename(version: u64, from: &str, to: &str) -> PendingCommand {
        PendingCommand {
            version,
            command: ColumnCommand::Rename {
                from: from.to_string(),
                to: to.to_string(),
            },
        }
    }

    fn drop_column(version: u64, name: &str) -> PendingCommand {
        PendingCommand {
            version,
            command: ColumnCommand::Drop(name.to_string()),
        }
    }

    #[test]
    fn a_pending_rename_reads_the_old_name() {
        let part = meta(&["a", "b"]);
        let pending = [rename(5, "b", "c")];
        assert_eq!(locate(&part, "c", &pending, 1, u64::MAX, 0), Some(1));
        assert_eq!(
            locate(&part, "b", &pending, 1, u64::MAX, 0),
            Some(1),
            "a reader of the old definition"
        );
        assert_eq!(
            locate(&part, "c", &pending, 5, u64::MAX, 0),
            None,
            "the part is past it, and has no c"
        );
        assert_eq!(
            locate(&part, "c", &pending, 1, 5, 0),
            None,
            "a mutation older than the command"
        );
    }

    /** A merge since the command wrote the new name. */
    #[test]
    fn a_rename_counts_only_for_a_part_with_the_old_name() {
        let part = meta(&["a", "c"]);
        assert_eq!(
            locate(&part, "c", &[rename(5, "b", "c")], 1, u64::MAX, 0),
            Some(1)
        );
    }

    #[test]
    fn a_dropped_name_is_another_column_now() {
        let part = meta(&["a", "b"]);
        let pending = [drop_column(5, "b")];
        assert_eq!(
            locate(&part, "b", &pending, 1, u64::MAX, 0),
            None,
            "ADD b after the DROP"
        );
        assert_eq!(
            locate(&part, "b", &pending, 5, u64::MAX, 0),
            Some(1),
            "the part is past it: a merge wrote the new b"
        );
    }

    #[test]
    fn a_rename_onto_a_dropped_name_finds_the_renamed_column() {
        let part = meta(&["a", "b"]);
        let pending = [drop_column(5, "b"), rename(6, "a", "b")];
        assert_eq!(locate(&part, "b", &pending, 1, u64::MAX, 0), Some(0));
    }

    #[test]
    fn chained_renames_resolve_back_to_original_stored_column() {
        let pending = [rename(5, "a", "b"), rename(6, "b", "c")];
        assert_eq!(
            locate(&meta(&["k", "a"]), "c", &pending, 1, u64::MAX, 1),
            Some(1),
            "unmerged part still holds original name a"
        );
        assert_eq!(
            locate(&meta(&["k", "b"]), "c", &pending, 1, u64::MAX, 1),
            Some(1),
            "part merged between the two renames holds intermediate name b"
        );
        assert_eq!(
            locate(&meta(&["k", "c"]), "c", &pending, 1, u64::MAX, 1),
            Some(1),
            "part merged after both renames already holds c"
        );
    }

    #[test]
    fn swapped_renames_resolve_each_column_to_its_pre_swap_source() {
        let part = meta(&["a", "b"]);
        let pending = [
            rename(5, "a", "tmp"),
            rename(6, "b", "a"),
            rename(7, "tmp", "b"),
        ];
        assert_eq!(locate(&part, "a", &pending, 1, u64::MAX, 0), Some(1));
        assert_eq!(locate(&part, "b", &pending, 1, u64::MAX, 1), Some(0));
    }

    #[test]
    fn drop_then_rename_new_column_onto_dropped_name_does_not_read_dropped_data() {
        // Old part has dropped `b`, not newly added `c` which was later renamed to `b`.
        let part = meta(&["a", "b"]);
        let pending = [drop_column(5, "b"), rename(6, "c", "b")];
        assert_eq!(locate(&part, "b", &pending, 1, u64::MAX, 1), None);
    }

    #[test]
    fn data_versions() {
        assert_eq!(data_version(PartName::new_block(4)), 4);
        assert_eq!(
            data_version(PartName {
                partition: crate::partition::PartitionId::ALL,
                min_block: 1,
                max_block: 3,
                level: 1,
                mutation: 7
            }),
            7
        );
    }
}
