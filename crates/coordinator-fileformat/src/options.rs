/*! Typed, statement-local options shared by input and output format adapters. */

/** The escaping grammar applied to one Regexp capture. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum RegexpValueFormat {
    Csv,
    Json,
    Escaped,
    Quoted,
    #[default]
    Raw,
}

impl RegexpValueFormat {
    pub const NAMES: &'static [&'static str] = &["CSV", "JSON", "Escaped", "Quoted", "Raw"];

    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMES
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name))
            .map(|index| {
                [
                    Self::Csv,
                    Self::Json,
                    Self::Escaped,
                    Self::Quoted,
                    Self::Raw,
                ][index]
            })
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Csv => "CSV",
            Self::Json => "JSON",
            Self::Escaped => "Escaped",
            Self::Quoted => "Quoted",
            Self::Raw => "Raw",
        }
    }
}

/** The UUID representation used in MessagePack output. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum MessagePackUuidFormat {
    #[default]
    Ext,
    String,
}

impl MessagePackUuidFormat {
    pub const NAMES: &'static [&'static str] = &["EXT", "STRING"];

    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("EXT") {
            Some(Self::Ext)
        } else if name.eq_ignore_ascii_case("STRING") {
            Some(Self::String)
        } else {
            None
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Ext => "EXT",
            Self::String => "STRING",
        }
    }
}

/** Compression supported by the Arrow IPC adapter. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ArrowCompression {
    None,
    #[default]
    Lz4Frame,
    Zstd,
}

impl ArrowCompression {
    pub const NAMES: &'static [&'static str] = &["none", "lz4_frame", "zstd"];

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "lz4_frame" => Some(Self::Lz4Frame),
            "zstd" => Some(Self::Zstd),
            _ => None,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lz4Frame => "lz4_frame",
            Self::Zstd => "zstd",
        }
    }
}

/** Compression supported by the Parquet adapter. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ParquetCompression {
    None,
    #[default]
    Zstd,
    Gzip,
}

impl ParquetCompression {
    pub const NAMES: &'static [&'static str] = &["none", "zstd", "gzip"];

    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "zstd" => Some(Self::Zstd),
            "gzip" => Some(Self::Gzip),
            _ => None,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Zstd => "zstd",
            Self::Gzip => "gzip",
        }
    }
}

/**
 * Format settings frozen for one bind or render operation. Decoders never read ambient
 * session state; the engine applies statement settings over a clone of the session value.
 */
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FormatOptions {
    pub regexp_pattern: String,
    pub regexp_value_format: RegexpValueFormat,
    pub regexp_skip_unmatched_lines: bool,
    pub protobuf_schema: String,
    pub protobuf_schema_directory: String,
    /**
     * Optional server-enforced confinement root for external Protobuf schemas.
     * Not settable from SQL; when `Some`, `protobuf_schema_directory` must resolve
     * inside this canonical directory.
     */
    pub protobuf_schema_root: Option<std::path::PathBuf>,
    pub protobuf_generate_schema: bool,
    pub messagepack_columns_per_row: u64,
    pub messagepack_uuid_format: MessagePackUuidFormat,
    pub arrow_compression: ArrowCompression,
    pub parquet_compression: ParquetCompression,
    pub parquet_rows_per_group: u64,
    pub parquet_bytes_per_group: u64,
    pub max_input_temp_file_bytes: u64,
    pub xlsx_sheet: String,
    pub xlsx_range: String,
    pub xlsx_header: bool,
    pub xlsx_skip_empty_rows: bool,
}

impl Default for FormatOptions {
    fn default() -> Self {
        Self {
            regexp_pattern: String::new(),
            regexp_value_format: RegexpValueFormat::Raw,
            regexp_skip_unmatched_lines: false,
            protobuf_schema: String::new(),
            protobuf_schema_directory: String::new(),
            protobuf_schema_root: None,
            protobuf_generate_schema: true,
            messagepack_columns_per_row: 0,
            messagepack_uuid_format: MessagePackUuidFormat::Ext,
            arrow_compression: ArrowCompression::Lz4Frame,
            parquet_compression: ParquetCompression::Zstd,
            parquet_rows_per_group: 1_000_000,
            parquet_bytes_per_group: 512 << 20,
            max_input_temp_file_bytes: 1 << 30,
            xlsx_sheet: String::new(),
            xlsx_range: String::new(),
            xlsx_header: true,
            xlsx_skip_empty_rows: true,
        }
    }
}

impl FormatOptions {
    /** Heap retained by owned option strings, including their spare capacity. */
    pub fn retained_bytes(&self) -> usize {
        self.regexp_pattern.capacity()
            + self.protobuf_schema.capacity()
            + self.protobuf_schema_directory.capacity()
            + self
                .protobuf_schema_root
                .as_ref()
                .map_or(0, |path| path.as_os_str().len())
            + self.xlsx_sheet.capacity()
            + self.xlsx_range.capacity()
    }
}

macro_rules! display_name {
    ($type:ty) => {
        impl std::fmt::Display for $type {
            fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str(self.name())
            }
        }
    };
}
display_name!(RegexpValueFormat);
display_name!(MessagePackUuidFormat);
display_name!(ArrowCompression);
display_name!(ParquetCompression);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_bounded_and_reference_compatible() {
        let options = FormatOptions::default();
        assert_eq!(options.arrow_compression, ArrowCompression::Lz4Frame);
        assert_eq!(options.parquet_compression, ParquetCompression::Zstd);
        assert_eq!(options.parquet_rows_per_group, 1_000_000);
        assert_eq!(options.parquet_bytes_per_group, 536_870_912);
        assert_eq!(options.max_input_temp_file_bytes, 1 << 30);
        assert!(options.xlsx_sheet.is_empty());
        assert!(options.xlsx_range.is_empty());
        assert!(options.xlsx_header);
        assert!(options.xlsx_skip_empty_rows);
        assert!(options.protobuf_generate_schema);
        assert_eq!(options.regexp_value_format, RegexpValueFormat::Raw);
        assert_eq!(options.messagepack_uuid_format, MessagePackUuidFormat::Ext);
    }

    #[test]
    fn enum_names_round_trip_without_ambient_defaults() {
        for name in RegexpValueFormat::NAMES {
            assert_eq!(RegexpValueFormat::from_name(name).unwrap().name(), *name);
            assert!(RegexpValueFormat::from_name(&name.to_lowercase()).is_some());
        }
        for name in MessagePackUuidFormat::NAMES {
            assert_eq!(
                MessagePackUuidFormat::from_name(name).unwrap().name(),
                *name
            );
        }
        for name in ArrowCompression::NAMES {
            assert_eq!(ArrowCompression::from_name(name).unwrap().name(), *name);
        }
        for name in ParquetCompression::NAMES {
            assert_eq!(ParquetCompression::from_name(name).unwrap().name(), *name);
        }
        assert!(ArrowCompression::from_name("gzip").is_none());
    }
}
