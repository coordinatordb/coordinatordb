/*!
 * How a block gives the columns of a table's rows. A block keeps the columns the table had when
 * it was made, and `ALTER TABLE` changes no block's `StorageMemory`: a column
 * is found by its name and converted when its type changed, and a block without it reads the
 * column as its type's default value, whatever `DEFAULT` the column declares.
 */

use std::sync::Arc;

use coordinator_columns::ColumnBuffer;
use coordinator_types::{CastMode, Caster, DataType, Result, Value};

use crate::block::BlockSchema;

/** A column of the table a read asks for. */
#[derive(Clone)]
pub struct ReadColumn {
    /** The column's name. */
    pub name: String,
    /** The column's type. */
    pub ty: DataType,
    /** The column's position in a row. */
    pub position: usize,
}

/** Where a block of one schema gives a [`ReadColumn`]. */
#[derive(Clone)]
pub enum ColumnSource {
    /** From the block's column at `index`, converted by `cast` when its type is another. */
    Stored {
        /** The column's index in the block. */
        index: usize,
        /** The conversion to the table's type. */
        cast: Option<Caster>,
    },
    /** The block does not hold it: every row reads this value. */
    Missing(Value),
}

impl ColumnSource {
    /**
     * Where a block of `schema` gives the column `name` of type `ty`.
     *
     * # Errors
     *
     * The errors of [`Caster::new`] for two types with no conversion, which `CHANGE TABLE`
     * refused already.
     */
    pub fn of(schema: &BlockSchema, name: &str, ty: &DataType) -> Result<ColumnSource> {
        let Some(index) = schema.index_of(name) else {
            return Ok(ColumnSource::Missing(ty.default_value()));
        };
        let cast = if schema.types[index] == *ty {
            None
        } else {
            Some(Caster::new(&schema.types[index], ty, CastMode::Cast)?)
        };
        Ok(ColumnSource::Stored { index, cast })
    }

    /**
     * The column's value in row `row` of a block's `columns`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` from a buffer's value, which a value pushed by its type never meets; the
     * conversion's errors.
     */
    pub fn value(&self, columns: &[Arc<ColumnBuffer>], row: usize) -> Result<Value> {
        match self {
            ColumnSource::Stored { index, cast: None } => columns[*index].value(row),
            ColumnSource::Stored {
                index,
                cast: Some(cast),
            } => cast.cast(columns[*index].value(row)?),
            ColumnSource::Missing(value) => Ok(value.clone()),
        }
    }
}

/** The sources of a read's columns for the blocks of one schema. */
pub struct BlockLayout {
    /** The schema the sources are for. */
    pub schema: Arc<BlockSchema>,
    /** One source per read column. */
    pub sources: Vec<ColumnSource>,
}

impl BlockLayout {
    /**
     * Where the blocks of `schema` give the columns of `read`.
     *
     * # Errors
     *
     * As [`ColumnSource::of`].
     */
    pub fn of(schema: &Arc<BlockSchema>, read: &[ReadColumn]) -> Result<BlockLayout> {
        let sources = read
            .iter()
            .map(|column| ColumnSource::of(schema, &column.name, &column.ty))
            .collect::<Result<_>>()?;
        Ok(BlockLayout {
            schema: Arc::clone(schema),
            sources,
        })
    }
}
