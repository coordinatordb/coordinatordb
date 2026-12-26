/*! Lazy recursive filesystem metadata and on-demand regular-file contents. */

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value};

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionBindContext,
    TableFunctionColumn, TableFunctionCursor, TableFunctionSource,
};
use crate::registry::{Arity, FunctionRegistry};

const CONTENT_COLUMN: usize = 7;

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "filesystem", Arity::Range(0, 1), Filesystem);
}

#[derive(Debug)]
struct Filesystem;

impl TableFunction for Filesystem {
    fn bind(
        &self,
        _: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let requested = match args.first() {
            Some(arg) => constant_string(arg)?,
            None => String::new(),
        };
        super::check_playground_path(host, &requested)?;
        let is_playground = super::is_playground_path(&requested);
        if !is_playground {
            host.check_external_source("filesystem")?;
        }
        let resources = host.resources();
        let root = if is_playground {
            host.playground_files_root()
                .filter(|root| root.exists())
                .or_else(|| host.user_files_root())
        } else {
            host.user_files_root()
        }
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ConfigurationError,
                "The filesystem table function requires a configured data directory",
            )
        })?;
        let all_files = root.canonicalize()?;
        let root = confined_path(&all_files, &requested)?;
        let relative = root
            .strip_prefix(&all_files)
            .expect("confined filesystem path remains inside its root")
            .to_string_lossy();
        if is_playground && !super::is_playground_path(&relative) {
            return Err(Error::new(
                ErrorCode::AccessDenied,
                "Playground path must stay inside the user's Playground namespace",
            ));
        }
        super::check_playground_path(host, &relative)?;
        Ok(BoundTableFunction::stream(
            columns(),
            Arc::new(FilesystemSource {
                hide_playground: root == all_files,
                root,
                max_file_bytes: resources.input.max_record_bytes as u64,
                memory: resources.memory.clone(),
            }),
        ))
    }
}

#[derive(Debug)]
struct FilesystemSource {
    root: PathBuf,
    hide_playground: bool,
    max_file_bytes: u64,
    memory: MemoryTracker,
}

impl TableFunctionSource for FilesystemSource {
    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        self.open_projected(None, None)
    }

    fn open_projected(
        &self,
        columns: Option<&[usize]>,
        _block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        let read_content = columns.is_none_or(|columns| columns.contains(&CONTENT_COLUMN));
        Ok(Box::new(FilesystemCursor {
            pending: vec![(self.root.clone(), 0)],
            read_content,
            hide_playground: self.hide_playground,
            max_file_bytes: self.max_file_bytes,
            memory: self.memory.clone(),
        }))
    }
}

struct FilesystemCursor {
    pending: Vec<(PathBuf, u16)>,
    read_content: bool,
    hide_playground: bool,
    max_file_bytes: u64,
    memory: MemoryTracker,
}

impl TableFunctionCursor for FilesystemCursor {
    fn next_row(&mut self, _: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        loop {
            let Some((path, depth)) = self.pending.pop() else {
                return Ok(None);
            };
            if self.hide_playground && path.file_name().is_some_and(|name| name == ".playground") {
                continue;
            }
            let metadata = std::fs::symlink_metadata(&path)?;
            if metadata.file_type().is_dir() {
                let mut children = Vec::new();
                for entry in std::fs::read_dir(&path)? {
                    children.push(entry?.path());
                }
                children.sort();
                for child in children.into_iter().rev() {
                    self.pending.push((child, depth.saturating_add(1)));
                }
            }
            return metadata_row(
                &path,
                depth,
                &metadata,
                self.read_content,
                self.max_file_bytes,
                &self.memory,
            )
            .map(Some);
        }
    }
}

#[cfg(unix)]
fn metadata_row(
    path: &Path,
    depth: u16,
    metadata: &std::fs::Metadata,
    read_content: bool,
    max_file_bytes: u64,
    memory: &MemoryTracker,
) -> Result<Row> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};

    let file_type = metadata.file_type();
    let (kind, regular) = if file_type.is_file() {
        ("regular", true)
    } else if file_type.is_dir() {
        ("directory", false)
    } else if file_type.is_symlink() {
        ("symlink", false)
    } else if file_type.is_block_device() {
        ("block", false)
    } else if file_type.is_char_device() {
        ("character", false)
    } else if file_type.is_fifo() {
        ("fifo", false)
    } else if file_type.is_socket() {
        ("socket", false)
    } else {
        ("unknown", false)
    };
    let parent = path.parent().unwrap_or(path).to_string_lossy().into_owned();
    let name = path
        .file_name()
        .unwrap_or(path.as_os_str())
        .to_string_lossy()
        .into_owned();
    let modified = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| {
            let micros = duration.as_secs() * 1_000_000 + u64::from(duration.subsec_nanos()) / 1000;
            Value::Int64(micros as i64)
        })
        .unwrap_or(Value::Null);
    let content = if regular && read_content {
        let size = metadata.size();
        if size > max_file_bytes {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!(
                    "File {} ({size} bytes) exceeds the filesystem content limit of {max_file_bytes} bytes",
                    path.display()
                ),
            ));
        }
        let mut held = Reservation::new(memory);
        held.grow(size)?;
        let file = std::fs::File::open(path)?;
        let mut bytes = Vec::with_capacity(size as usize);
        file.take(max_file_bytes.saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > max_file_bytes {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!(
                    "File {} exceeds the filesystem content limit of {max_file_bytes} bytes",
                    path.display()
                ),
            ));
        }
        Value::string(bytes)
    } else {
        Value::Null
    };
    let mode = metadata.permissions().mode();
    let permission = |bit: u32| Value::UInt64(u64::from(mode & bit != 0));
    Ok(vec![
        Value::string(parent),
        Value::string(&name),
        enum_value(kind)?,
        if regular {
            Value::UInt64(metadata.size())
        } else {
            Value::Null
        },
        Value::UInt64(u64::from(depth)),
        modified,
        Value::UInt64(u64::from(file_type.is_symlink())),
        content,
        permission(0o400),
        permission(0o200),
        permission(0o100),
        permission(0o040),
        permission(0o020),
        permission(0o010),
        permission(0o004),
        permission(0o002),
        permission(0o001),
        permission(0o2000),
        permission(0o4000),
        permission(0o1000),
        Value::string(name),
    ])
}

#[cfg(not(unix))]
fn metadata_row(
    _path: &Path,
    _depth: u16,
    _metadata: &std::fs::Metadata,
    _read_content: bool,
    _max_file_bytes: u64,
    _memory: &MemoryTracker,
) -> Result<Row> {
    Err(Error::new(
        ErrorCode::UnsupportedFeature,
        "Filesystem permission metadata requires Unix",
    ))
}

fn enum_value(name: &str) -> Result<Value> {
    let index = FILE_TYPES
        .iter()
        .position(|candidate| *candidate == name)
        .ok_or_else(|| Error::internal("unknown filesystem entry type"))?;
    Ok(Value::Int64(index as i64))
}

const FILE_TYPES: &[&str] = &[
    "none",
    "not_found",
    "regular",
    "directory",
    "symlink",
    "block",
    "character",
    "fifo",
    "socket",
    "unknown",
];

fn columns() -> Vec<TableFunctionColumn> {
    let enum_type = format!(
        "Enum8({})",
        FILE_TYPES
            .iter()
            .enumerate()
            .map(|(index, name)| format!("'{name}' = {index}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let definitions = [
        ("path", "String"),
        ("name", "String"),
        ("type", &enum_type),
        ("size", "Nullable(UInt64)"),
        ("depth", "UInt16"),
        ("modification_time", "Nullable(DateTime64(6))"),
        ("is_symlink", "Bool"),
        ("content", "Nullable(String)"),
        ("owner_read", "Bool"),
        ("owner_write", "Bool"),
        ("owner_exec", "Bool"),
        ("group_read", "Bool"),
        ("group_write", "Bool"),
        ("group_exec", "Bool"),
        ("others_read", "Bool"),
        ("others_write", "Bool"),
        ("others_exec", "Bool"),
        ("set_gid", "Bool"),
        ("set_uid", "Bool"),
        ("sticky_bit", "Bool"),
        ("file", "String"),
    ];
    definitions
        .into_iter()
        .map(|(name, ty)| {
            let column =
                TableFunctionColumn::new(name, DataType::from_name(ty).expect("filesystem schema"));
            if name == "file" {
                column.hidden()
            } else {
                column
            }
        })
        .collect()
}

fn confined_path(root: &Path, requested: &str) -> Result<PathBuf> {
    let root = root.canonicalize()?;
    let candidate = if Path::new(requested).is_absolute() {
        PathBuf::from(requested)
    } else {
        root.join(requested)
    };
    let candidate = candidate.canonicalize()?;
    if !candidate.starts_with(&root) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Filesystem path must stay inside the user-files root",
        ));
    }
    Ok(candidate)
}

fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant String",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant String",
        ));
    }
    value
        .and_then(Value::as_bytes)
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a String"))
        .and_then(|bytes| {
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| Error::new(ErrorCode::IncorrectData, "Expected UTF-8 text"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_schema_has_hidden_file_alias_and_zero_based_enum() {
        let columns = columns();
        assert_eq!(columns.len(), 21);
        assert_eq!(columns[CONTENT_COLUMN].name, "content");
        assert_eq!(columns[20].name, "file");
        assert!(columns[20].hidden);
        assert!(columns[2].data_type.to_string().contains("'none' = 0"));
        assert!(columns[2].data_type.to_string().contains("'regular' = 2"));
    }
}
