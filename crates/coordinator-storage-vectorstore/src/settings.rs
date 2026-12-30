/*! Validated table settings for `ENGINE = VectorStore`. */

use coordinator_catalog::TableDef;
use coordinator_sql::{Literal, NumberValue, Setting, StorageClause};
use coordinator_storage::{no_arguments, unknown_setting};
use coordinator_types::{Error, ErrorCode, Result, VectorQuantization};

use crate::ENGINE_NAME;

/** Quantization policy chosen for in-RAM ANN vector codes. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QuantizationMode {
    /** Automatically pick SQ8 (`i8`) for low RSS + exact disk rescore. */
    #[default]
    Auto,
    F32,
    F16,
    BF16,
    I8,
    B1,
}

impl QuantizationMode {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "f32" => Some(Self::F32),
            "f16" => Some(Self::F16),
            "bf16" => Some(Self::BF16),
            "i8" | "sq8" => Some(Self::I8),
            "b1" | "bq" => Some(Self::B1),
            _ => None,
        }
    }

    /** Resolve concrete quantization for a vector index definition. */
    pub fn resolve(self, def_quant: VectorQuantization, dims: usize) -> VectorQuantization {
        match self {
            Self::Auto => match def_quant {
                VectorQuantization::B1 => VectorQuantization::B1,
                VectorQuantization::I8 => VectorQuantization::I8,
                _ => {
                    if dims > 16 {
                        VectorQuantization::I8
                    } else {
                        VectorQuantization::F32
                    }
                }
            },
            Self::F32 => VectorQuantization::F32,
            Self::F16 => VectorQuantization::F16,
            Self::BF16 => VectorQuantization::BF16,
            Self::I8 => VectorQuantization::I8,
            Self::B1 => VectorQuantization::B1,
        }
    }
}

/** Validated `VectorStore` settings controlling RAM/disk trade-offs, indexing, and compaction. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    pub quantization: QuantizationMode,
    pub rescore_multiplier: usize,
    pub prefilter_threshold: u64,
    pub auto_payload_index: bool,
    pub max_segments: usize,
    pub graph_m: usize,
    pub graph_ef_construction: usize,
    pub graph_ef_search: usize,
    pub sync_on_insert: bool,
    pub on_disk_vectors: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            quantization: QuantizationMode::Auto,
            rescore_multiplier: 4,
            prefilter_threshold: 8_192,
            auto_payload_index: true,
            max_segments: 8,
            graph_m: 16,
            graph_ef_construction: 128,
            graph_ef_search: 112,
            sync_on_insert: false,
            on_disk_vectors: true,
        }
    }
}

impl Settings {
    /** Parse and validate `VectorStore` settings from `clause`. */
    pub fn validate(table: &TableDef, clause: Option<&StorageClause>) -> Result<Self> {
        let mut out = Self::default();
        let Some(clause) = clause else {
            return Ok(out);
        };
        no_arguments(ENGINE_NAME, table, clause)?;
        for setting in &clause.settings {
            out.apply(table, setting)?;
        }
        Ok(out)
    }

    /** Load settings from a bound table definition. */
    pub fn of(table: &TableDef) -> Result<Self> {
        Self::validate(table, table.storage.clause.as_ref())
    }

    fn apply(&mut self, table: &TableDef, setting: &Setting) -> Result<()> {
        match setting.name.as_str() {
            "quantization" => {
                let text = text_value(table, setting)?;
                self.quantization = QuantizationMode::from_name(text).ok_or_else(|| {
                    invalid_value(
                        table,
                        setting,
                        "expected 'auto', 'sq8'/'i8', 'bq'/'b1', 'f16', 'bf16', or 'f32'",
                    )
                })?;
            }
            "rescore_multiplier" => {
                let v = u64_value(table, setting)?;
                if !(1..=64).contains(&v) {
                    return Err(invalid_value(table, setting, "expected integer in 1..=64"));
                }
                self.rescore_multiplier = v as usize;
            }
            "prefilter_threshold" => {
                self.prefilter_threshold = u64_value(table, setting)?;
            }
            "auto_payload_index" => {
                self.auto_payload_index = bool_value(table, setting)?;
            }
            "max_segments" => {
                let v = u64_value(table, setting)?;
                if !(1..=256).contains(&v) {
                    return Err(invalid_value(table, setting, "expected integer in 1..=256"));
                }
                self.max_segments = v as usize;
            }
            "graph_m" => {
                let v = u64_value(table, setting)?;
                if !(4..=128).contains(&v) {
                    return Err(invalid_value(table, setting, "expected integer in 4..=128"));
                }
                self.graph_m = v as usize;
            }
            "graph_ef_construction" => {
                let v = u64_value(table, setting)?;
                if !(16..=2048).contains(&v) {
                    return Err(invalid_value(
                        table,
                        setting,
                        "expected integer in 16..=2048",
                    ));
                }
                self.graph_ef_construction = v as usize;
            }
            "graph_ef_search" => {
                let v = u64_value(table, setting)?;
                if !(8..=4096).contains(&v) {
                    return Err(invalid_value(
                        table,
                        setting,
                        "expected integer in 8..=4096",
                    ));
                }
                self.graph_ef_search = v as usize;
            }
            "sync_on_insert" => {
                self.sync_on_insert = bool_value(table, setting)?;
            }
            "on_disk_vectors" => {
                self.on_disk_vectors = bool_value(table, setting)?;
            }
            _ => return Err(unknown_setting(ENGINE_NAME, table, setting)),
        }
        Ok(())
    }
}

fn text_value<'a>(table: &TableDef, setting: &'a Setting) -> Result<&'a str> {
    match &setting.value {
        Literal::Text(s) => Ok(s.as_str()),
        _ => Err(invalid_value(table, setting, "expected a string value")),
    }
}

fn u64_value(table: &TableDef, setting: &Setting) -> Result<u64> {
    match &setting.value {
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(v) => Ok(v),
            NumberValue::Int64(v) if v >= 0 => Ok(v as u64),
            _ => Err(invalid_value(
                table,
                setting,
                "expected a non-negative integer",
            )),
        },
        _ => Err(invalid_value(
            table,
            setting,
            "expected a non-negative integer",
        )),
    }
}

fn bool_value(table: &TableDef, setting: &Setting) -> Result<bool> {
    match &setting.value {
        Literal::True => Ok(true),
        Literal::False => Ok(false),
        Literal::Number(n) => match n.value {
            NumberValue::UInt64(0) | NumberValue::Int64(0) => Ok(false),
            NumberValue::UInt64(1) | NumberValue::Int64(1) => Ok(true),
            _ => Err(invalid_value(table, setting, "expected 0 or 1")),
        },
        Literal::Text(s) if s.eq_ignore_ascii_case("true") => Ok(true),
        Literal::Text(s) if s.eq_ignore_ascii_case("false") => Ok(false),
        _ => Err(invalid_value(table, setting, "expected 0 or 1")),
    }
}

fn invalid_value(table: &TableDef, setting: &Setting, detail: &str) -> Error {
    Error::new(
        ErrorCode::InvalidSettingValue,
        format!(
            "table engine {ENGINE_NAME} invalid setting {} for {}: {detail}",
            setting.name, table.name
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding};
    use coordinator_sql::{Statement, parse};
    use coordinator_types::DataType;

    #[test]
    fn accepts_sql_boolean_literals_for_vectorstore_bool_settings() {
        let sql = "CREATE TABLE t (id UInt64, v Array(Float32)) \
                   ENGINE = VectorStore \
                   SETTINGS sync_on_insert = true, on_disk_vectors = false, auto_payload_index = false";
        let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
            unreachable!()
        };
        let def = TableDef {
            name: "t".to_owned(),
            columns: vec![ColumnDef::new("id", DataType::UInt64)],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: ENGINE_NAME.to_owned(),
                table_id: 1,
                clause: stmt.storage.clone(),
                ..StorageBinding::default()
            },
        };
        let settings = Settings::of(&def).unwrap();
        assert!(settings.sync_on_insert);
        assert!(!settings.on_disk_vectors);
        assert!(!settings.auto_payload_index);
    }
}
