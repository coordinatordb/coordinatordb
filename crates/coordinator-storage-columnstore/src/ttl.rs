/*! Lifecycle compilation, temporal values, and per-part expiration statistics. */

use std::sync::{Arc, OnceLock};

use coordinator_blocks::Method;
use coordinator_catalog::TableDef;
use coordinator_expr::{EvalContext, FnContext, SubqueryId};
use coordinator_files::FileStore;
use coordinator_sql::{CodecSpec, Literal, NumberValue};
use coordinator_storage::{TtlCompilerSlot, TtlProgram};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use crate::part::meta::{PartTtl, TtlColumnRange, TtlRange};

/** A table's lazily compiled lifecycle definition. */
#[derive(Default)]
pub struct Ttls {
    compiled: OnceLock<std::result::Result<Arc<TtlProgram>, Error>>,
}

impl Ttls {
    /** Compile the definition once for this table shape. */
    pub fn get(&self, files: &dyn FileStore, def: &TableDef) -> Result<Arc<TtlProgram>> {
        self.compiled
            .get_or_init(|| files.caches().get::<TtlCompilerSlot>().compile(def))
            .clone()
    }
}

/** A validated block codec and its canonical persisted name. */
#[derive(Clone)]
pub struct BlockCodec {
    /** The method stored in every compressed block header. */
    pub method: Method,
    /** The writer level, significant only for ZSTD. */
    pub level: i32,
    /** The canonical name stored in part metadata. */
    pub name: String,
}

/** Validate a lifecycle codec and resolve its writer options. */
pub fn codec(spec: &CodecSpec) -> Result<BlockCodec> {
    let name = spec.name.to_ascii_uppercase();
    if matches!(name.as_str(), "NONE" | "LZ4") {
        if !spec.args.is_empty() {
            return Err(invalid_codec(format!("{name} takes no arguments")));
        }
        return Ok(BlockCodec {
            method: if name == "NONE" {
                Method::None
            } else {
                Method::Lz4
            },
            level: 0,
            name: name.clone(),
        });
    }
    if !matches!(name.as_str(), "ZSTD" | "ZSTD_DICT") {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("unsupported block codec {}", spec.name),
        ));
    }
    let level = match spec.args.as_slice() {
        [] => 3,
        [Literal::Number(number)] => match number.value {
            NumberValue::UInt64(level) if level <= 22 => level as i32,
            NumberValue::Int64(level) if (-5..=22).contains(&level) => level as i32,
            _ => {
                return Err(invalid_codec(format!(
                    "{name} level must be an integer from -5 to 22"
                )));
            }
        },
        _ => {
            return Err(invalid_codec(format!(
                "{name} takes at most one integer level"
            )));
        }
    };
    let method = if name == "ZSTD_DICT" {
        Method::ZstdDict
    } else {
        Method::Zstd
    };
    Ok(BlockCodec {
        method,
        level,
        name: format!("{name}({level})"),
    })
}

/** Construct an invalid codec definition error. */
fn invalid_codec(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::InvalidDefinition, message.into())
}

/** Expression context captured once for a lifecycle merge task. */
pub struct LifecycleContext {
    database: Arc<str>,
    now_millis: i64,
    random: u64,
}

impl LifecycleContext {
    /** Bind function evaluation to the table's database and the task's timestamp. */
    pub fn new(program: &TtlProgram, now: i128) -> LifecycleContext {
        LifecycleContext {
            database: Arc::clone(&program.current_database),
            now_millis: (now / 1_000_000).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
            random: 0x4d595df4d0f33173,
        }
    }

    /** Produce the next xorshift value for functions that explicitly need randomness. */
    fn draw(&mut self) -> u64 {
        let mut value = self.random;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.random = value;
        value
    }
}

impl FnContext for LifecycleContext {
    fn current_database(&self) -> &str {
        &self.database
    }

    fn now_unix_millis(&self) -> i64 {
        self.now_millis
    }

    fn random_i64(&mut self) -> i64 {
        self.draw() as i64
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.draw().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

impl EvalContext for LifecycleContext {
    fn eval_scalar_subquery(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<Value> {
        Err(Error::internal(
            "lifecycle subquery without a query context",
        ))
    }

    fn eval_exists(&mut self, _id: SubqueryId, _regs: &[Value]) -> Result<bool> {
        Err(Error::internal(
            "lifecycle subquery without a query context",
        ))
    }

    fn eval_in_subquery(
        &mut self,
        _id: SubqueryId,
        _probe: &Value,
        _regs: &[Value],
    ) -> Result<Option<bool>> {
        Err(Error::internal(
            "lifecycle subquery without a query context",
        ))
    }
}

/** Statistics accumulated while a part's output rows are written. */
pub struct LifecycleStats {
    /** The metadata under construction; present entries have known NULL-only ranges. */
    pub part: PartTtl,
}

impl LifecycleStats {
    /** Start known statistics for every rule of `program`. */
    pub fn new(program: &TtlProgram, table: &TableDef) -> LifecycleStats {
        LifecycleStats {
            part: PartTtl {
                rules: program
                    .rules
                    .iter()
                    .map(|rule| TtlRange {
                        id: rule.id.to_string(),
                        min: None,
                        max: None,
                    })
                    .collect(),
                columns: program
                    .columns
                    .iter()
                    .map(|rule| TtlColumnRange {
                        column: table.columns[rule.position].name.clone(),
                        expired: false,
                        range: TtlRange {
                            id: rule.id.to_string(),
                            min: None,
                            max: None,
                        },
                    })
                    .collect(),
                codec: "LZ4".to_string(),
                disk: "default".to_string(),
            },
        }
    }

    /** Fold one table-rule value into its range. */
    pub fn table_value(&mut self, index: usize, ty: &DataType, value: &Value) -> Result<()> {
        observe(&mut self.part.rules[index], ty, value)
    }

    /** Fold one column-rule value into its range. */
    pub fn column_value(&mut self, index: usize, ty: &DataType, value: &Value) -> Result<()> {
        observe(&mut self.part.columns[index].range, ty, value)
    }
}

/** Fold one temporal value into `range`; NULL does not create an expiration bound. */
fn observe(range: &mut TtlRange, ty: &DataType, value: &Value) -> Result<()> {
    let Some(instant) = expiration(ty, value)? else {
        return Ok(());
    };
    range.min = Some(range.min.map_or(instant, |old| old.min(instant)));
    range.max = Some(range.max.map_or(instant, |old| old.max(instant)));
    Ok(())
}

/** Convert a temporal value to nanoseconds since the Unix epoch; NULL never expires. */
pub fn expiration(ty: &DataType, value: &Value) -> Result<Option<i128>> {
    coordinator_storage::ttl_expiration(ty, value)
}

/** The current Unix timestamp in nanoseconds, including dates before 1970. */
pub fn unix_nanos() -> i128 {
    coordinator_storage::ttl_unix_nanos()
}

/** Find a table rule's known range by its canonical identity. */
pub fn table_range<'a>(part: &'a PartTtl, id: &str) -> Option<&'a TtlRange> {
    part.rules.iter().find(|range| range.id == id)
}

/** Find a column rule's known range by its canonical identity. */
pub fn column_range<'a>(part: &'a PartTtl, id: &str) -> Option<&'a TtlRange> {
    part.columns
        .iter()
        .find(|column| column.range.id == id)
        .map(|column| &column.range)
}

/** Whether a column rule's values were already eliminated from the part. */
pub fn column_expired(part: &PartTtl, id: &str) -> bool {
    part.columns
        .iter()
        .any(|column| column.range.id == id && column.expired)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporal_values_use_their_declared_physical_units() {
        assert_eq!(
            expiration(&DataType::Date, &Value::UInt64(1)).unwrap(),
            Some(86_400_000_000_000)
        );
        assert_eq!(
            expiration(&DataType::Date32, &Value::Int64(-1)).unwrap(),
            Some(-86_400_000_000_000)
        );
        assert_eq!(
            expiration(&DataType::DateTime(None), &Value::UInt64(2)).unwrap(),
            Some(2_000_000_000)
        );
        assert_eq!(
            expiration(&DataType::DateTime64(6, None), &Value::Int64(3)).unwrap(),
            Some(3_000)
        );
        assert_eq!(expiration(&DataType::Date, &Value::Null).unwrap(), None);
    }
}
