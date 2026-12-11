/*!
 * Sparse value patches made by a lightweight `UPDATE`. A patched part keeps its original column
 * files and stores only the changed values, each against its physical row number. A new patch
 * replaces the part's previous one, so a reader applies at most one value to a row and column.
 * Merges read through the patch and therefore materialize it in their output.
 */

use std::sync::Arc;

use coordinator_blocks::{Method, read_block, write_block};
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_files::FileStore;
use coordinator_types::{DataType, Error, Result, Value};

const PATCH_VERSION: u8 = 1;

/** The changed columns of one part. */
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Patch {
    pub columns: Vec<Arc<PatchColumn>>,
}

/** The changed values of one column, ordered by physical row number. */
#[derive(Debug, Clone, PartialEq)]
pub struct PatchColumn {
    pub name: String,
    pub ty: DataType,
    pub rows: Vec<(u64, Value)>,
}

impl Patch {
    /** The patch of the column `name`, when the part changes it. */
    pub fn column(&self, name: &str) -> Option<Arc<PatchColumn>> {
        self.columns
            .iter()
            .find(|column| column.name == name)
            .map(Arc::clone)
    }

    /** The patch of the column `name` as a mutable list, adding an empty one when needed. */
    pub fn column_mut(&mut self, name: &str, ty: &DataType) -> &mut PatchColumn {
        let index = match self.columns.iter().position(|column| column.name == name) {
            Some(index) => index,
            None => {
                self.columns.push(Arc::new(PatchColumn {
                    name: name.to_string(),
                    ty: ty.clone(),
                    rows: Vec::new(),
                }));
                self.columns.len() - 1
            }
        };
        Arc::make_mut(&mut self.columns[index])
    }

    /** Drop empty columns and order the rest by name for a stable file. */
    pub fn normalize(&mut self) {
        self.columns.retain(|column| !column.rows.is_empty());
        self.columns.sort_by(|a, b| a.name.cmp(&b.name));
    }

    /** Whether no value remains patched. */
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /**
     * Merge `delta` on top of `self`: for any `(column, row)` present in both, `delta` wins.
     * Both input columns must have rows sorted ascending by physical row ID.
     */
    pub fn merge_overlay(&self, delta: &Patch) -> Patch {
        if self.is_empty() {
            return delta.clone();
        }
        if delta.is_empty() {
            return self.clone();
        }
        let mut out = self.clone();
        for dcol in &delta.columns {
            let target = out.column_mut(&dcol.name, &dcol.ty);
            if target.rows.is_empty() {
                target.rows = dcol.rows.clone();
                continue;
            }
            let mut merged = Vec::with_capacity(target.rows.len() + dcol.rows.len());
            let (mut i, mut j) = (0usize, 0usize);
            while i < target.rows.len() && j < dcol.rows.len() {
                match target.rows[i].0.cmp(&dcol.rows[j].0) {
                    std::cmp::Ordering::Less => {
                        merged.push(target.rows[i].clone());
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        merged.push(dcol.rows[j].clone());
                        j += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        merged.push(dcol.rows[j].clone());
                        i += 1;
                        j += 1;
                    }
                }
            }
            merged.extend_from_slice(&target.rows[i..]);
            merged.extend_from_slice(&dcol.rows[j..]);
            target.rows = merged;
        }
        out.normalize();
        out
    }
}

/**
 * Write `patch` to `path`, returning its compressed length. The caller writes into a temporary
 * part directory and records the returned length in the part's metadata.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store and `INTERNAL_ERROR` for a value of the wrong type.
 */
pub fn write_patch(files: &dyn FileStore, path: &str, patch: &Patch, sync: bool) -> Result<u64> {
    let mut data = vec![PATCH_VERSION];
    write_var_uint(patch.columns.len() as u64, &mut data);
    for column in &patch.columns {
        write_string(&column.name, &mut data);
        write_string(&column.ty.to_string(), &mut data);
        write_var_uint(column.rows.len() as u64, &mut data);
        let mut previous = 0;
        for &(row, ref value) in &column.rows {
            write_var_uint(row - previous, &mut data);
            write_value(&column.ty, value, &mut data)?;
            previous = row;
        }
    }
    let mut block = Vec::new();
    write_block(Method::Lz4, &data, &mut block)?;
    let file = files.create(path)?;
    file.write_all_at(&block, 0)?;
    if sync {
        file.sync()?;
    }
    Ok(block.len() as u64)
}

/**
 * Read a patch of a part with `part_rows` rows.
 *
 * # Errors
 *
 * `IO_ERROR`, `CHECKSUM_DOESNT_MATCH`, or `CANNOT_DECOMPRESS` from the file, and `FORMAT_ERROR`
 * for an invalid record, a duplicate column or row, a row outside the part, or trailing data.
 */
pub fn read_patch(files: &dyn FileStore, path: &str, part_rows: u64) -> Result<Patch> {
    let context = |error: Error| error.with_context(format_args!("patch file {path}"));
    let file = files.open(path).map_err(context)?;
    let mut bytes = vec![0; file.len().map_err(context)? as usize];
    file.read_exact_at(&mut bytes, 0).map_err(context)?;
    let mut data = Vec::new();
    let used = read_block(&bytes, &mut data).map_err(context)?;
    if used != bytes.len() {
        return Err(context(Error::format("data follows the patch block")));
    }
    decode(&data, part_rows).map_err(context)
}

fn decode(bytes: &[u8], part_rows: u64) -> Result<Patch> {
    let (&version, mut input) = bytes
        .split_first()
        .ok_or_else(|| Error::format("the patch record is empty"))?;
    if version != PATCH_VERSION {
        return Err(Error::format(format!("patch record version {version}")));
    }
    let input = &mut input;
    let count = read_count(input)?;
    let mut columns = Vec::with_capacity(count);
    for _ in 0..count {
        let name = read_string(input)?;
        if columns
            .iter()
            .any(|column: &Arc<PatchColumn>| column.name == name)
        {
            return Err(Error::format(format!(
                "the patch holds column {name} more than once"
            )));
        }
        let ty = DataType::from_name(&read_string(input)?).map_err(|error| {
            Error::format(format!("the type of column {name}: {}", error.message()))
        })?;
        let rows = read_count(input)?;
        let mut changed = Vec::with_capacity(rows);
        let mut previous = None;
        for _ in 0..rows {
            let delta = read_var_uint(input)?;
            let row = previous.map_or(Ok(delta), |last: u64| {
                last.checked_add(delta)
                    .ok_or_else(|| Error::format("a patched row number overflows"))
            })?;
            if previous.is_some_and(|last| row <= last) || row >= part_rows {
                return Err(Error::format(format!(
                    "patched row {row} is outside or unordered for a part of {part_rows} rows"
                )));
            }
            changed.push((row, read_value(&ty, input)?));
            previous = Some(row);
        }
        columns.push(Arc::new(PatchColumn {
            name,
            ty,
            rows: changed,
        }));
    }
    if !input.is_empty() {
        return Err(Error::format("data follows the patch record"));
    }
    Ok(Patch { columns })
}

fn write_string(text: &str, out: &mut Vec<u8>) {
    write_var_uint(text.len() as u64, out);
    out.extend_from_slice(text.as_bytes());
}

fn read_string(input: &mut &[u8]) -> Result<String> {
    let len = read_var_uint(input)?;
    if len > input.len() as u64 {
        return Err(Error::format("the patch record ends inside a string"));
    }
    let (bytes, rest) = input.split_at(len as usize);
    *input = rest;
    String::from_utf8(bytes.to_vec())
        .map_err(|_| Error::format("a column name in the patch is not UTF-8"))
}

fn read_count(input: &mut &[u8]) -> Result<usize> {
    let count = usize::try_from(read_var_uint(input)?)
        .map_err(|_| Error::format("a patch entry count is too large"))?;
    if count > input.len() {
        return Err(Error::format(format!(
            "{count} patch entries in {} bytes",
            input.len()
        )));
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;
    use coordinator_types::ErrorCode;

    #[test]
    fn a_patch_round_trips_sparse_values() {
        let files = MemFiles::new();
        files.create_dir("p").unwrap();
        let patch = Patch {
            columns: vec![Arc::new(PatchColumn {
                name: "v".into(),
                ty: DataType::String,
                rows: vec![(1, Value::string("a")), (9, Value::string("b"))],
            })],
        };
        let len = write_patch(&files, "p/patch", &patch, true).unwrap();
        assert_eq!(files.open("p/patch").unwrap().len().unwrap(), len);
        assert_eq!(read_patch(&files, "p/patch", 10).unwrap(), patch);
    }

    #[test]
    fn every_truncated_patch_is_rejected() {
        let files = MemFiles::new();
        files.create_dir("p").unwrap();
        let patch = Patch {
            columns: vec![Arc::new(PatchColumn {
                name: "v".into(),
                ty: DataType::Int64,
                rows: vec![(3, Value::Int64(7))],
            })],
        };
        write_patch(&files, "p/patch", &patch, false).unwrap();
        let file = files.open("p/patch").unwrap();
        let mut bytes = vec![0; file.len().unwrap() as usize];
        file.read_exact_at(&mut bytes, 0).unwrap();
        let mut data = Vec::new();
        read_block(&bytes, &mut data).unwrap();
        for end in 0..data.len() {
            assert_eq!(
                decode(&data[..end], 10).unwrap_err().error_code(),
                ErrorCode::FormatError,
                "{end}"
            );
        }
    }
}
