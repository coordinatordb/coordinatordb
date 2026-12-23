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

/** Chart type selected for the `chart` output format. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ChartKind {
    #[default]
    Auto,
    Line,
    Bar,
    Scatter,
    Heatmap,
}

impl ChartKind {
    pub const NAMES: &'static [&'static str] = &["auto", "line", "bar", "scatter", "heatmap"];

    /** Parse a chart kind name case-insensitively. */
    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMES
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name))
            .map(|index| {
                [
                    Self::Auto,
                    Self::Line,
                    Self::Bar,
                    Self::Scatter,
                    Self::Heatmap,
                ][index]
            })
    }

    /** Return the canonical lowercase name of this chart kind. */
    pub const fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Line => "line",
            Self::Bar => "bar",
            Self::Scatter => "scatter",
            Self::Heatmap => "heatmap",
        }
    }
}

/** Output renderer selected for the `chart` output format. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ChartRender {
    #[default]
    Auto,
    Text,
    Svg,
}

impl ChartRender {
    pub const NAMES: &'static [&'static str] = &["auto", "text", "svg"];

    /** Parse a chart renderer name case-insensitively. */
    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMES
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name))
            .map(|index| [Self::Auto, Self::Text, Self::Svg][index])
    }

    /** Return the canonical lowercase name of this chart renderer. */
    pub const fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Text => "text",
            Self::Svg => "svg",
        }
    }
}

/** ANSI color mode for text charts rendered by the `chart` output format. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ChartColor {
    #[default]
    Auto,
    On,
    Off,
}

impl ChartColor {
    pub const NAMES: &'static [&'static str] = &["auto", "on", "off"];

    /** Parse a chart color mode name case-insensitively. */
    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMES
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name))
            .map(|index| [Self::Auto, Self::On, Self::Off][index])
    }

    /** Return the canonical lowercase name of this chart color mode. */
    pub const fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::On => "on",
            Self::Off => "off",
        }
    }
}

/** Character set for text charts rendered by the `chart` output format. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ChartCharset {
    #[default]
    Unicode,
    Ascii,
}

impl ChartCharset {
    pub const NAMES: &'static [&'static str] = &["unicode", "ascii"];

    /** Parse a chart character set name case-insensitively. */
    pub fn from_name(name: &str) -> Option<Self> {
        Self::NAMES
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name))
            .map(|index| [Self::Unicode, Self::Ascii][index])
    }

    /** Return the canonical lowercase name of this chart character set. */
    pub const fn name(self) -> &'static str {
        match self {
            Self::Unicode => "unicode",
            Self::Ascii => "ascii",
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
    pub chart_kind: ChartKind,
    pub chart_render: ChartRender,
    pub chart_x_column: String,
    pub chart_y_columns: String,
    pub chart_series_column: String,
    pub chart_value_columns: String,
    pub chart_heading: String,
    pub chart_text_cols: u64,
    pub chart_text_rows: u64,
    pub chart_svg_width: u64,
    pub chart_svg_height: u64,
    pub chart_heatmap_bins: u64,
    pub max_chart_rows: u64,
    pub chart_color: ChartColor,
    pub chart_charset: ChartCharset,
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
            chart_kind: ChartKind::Auto,
            chart_render: ChartRender::Auto,
            chart_x_column: String::new(),
            chart_y_columns: String::new(),
            chart_series_column: String::new(),
            chart_value_columns: String::new(),
            chart_heading: String::new(),
            chart_text_cols: 0,
            chart_text_rows: 0,
            chart_svg_width: 0,
            chart_svg_height: 0,
            chart_heatmap_bins: 0,
            max_chart_rows: 1_000_000,
            chart_color: ChartColor::Auto,
            chart_charset: ChartCharset::Unicode,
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
            + self.chart_x_column.capacity()
            + self.chart_y_columns.capacity()
            + self.chart_series_column.capacity()
            + self.chart_value_columns.capacity()
            + self.chart_heading.capacity()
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
display_name!(ChartKind);
display_name!(ChartRender);
display_name!(ChartColor);
display_name!(ChartCharset);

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
        assert_eq!(options.chart_kind, ChartKind::Auto);
        assert_eq!(options.chart_render, ChartRender::Auto);
        assert!(options.chart_x_column.is_empty());
        assert!(options.chart_y_columns.is_empty());
        assert!(options.chart_series_column.is_empty());
        assert!(options.chart_value_columns.is_empty());
        assert!(options.chart_heading.is_empty());
        assert_eq!(options.chart_text_cols, 0);
        assert_eq!(options.chart_text_rows, 0);
        assert_eq!(options.chart_svg_width, 0);
        assert_eq!(options.chart_svg_height, 0);
        assert_eq!(options.chart_heatmap_bins, 0);
        assert_eq!(options.max_chart_rows, 1_000_000);
        assert_eq!(options.chart_color, ChartColor::Auto);
        assert_eq!(options.chart_charset, ChartCharset::Unicode);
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
        for name in ChartKind::NAMES {
            let parsed = ChartKind::from_name(name).unwrap();
            assert_eq!(parsed.name(), *name);
            assert_eq!(parsed.to_string(), *name);
            assert_eq!(
                ChartKind::from_name(&name.to_ascii_uppercase()),
                Some(parsed)
            );
        }
        assert!(ChartKind::from_name("pie").is_none());
        for name in ChartRender::NAMES {
            let parsed = ChartRender::from_name(name).unwrap();
            assert_eq!(parsed.name(), *name);
            assert_eq!(parsed.to_string(), *name);
            assert_eq!(
                ChartRender::from_name(&name.to_ascii_uppercase()),
                Some(parsed)
            );
        }
        assert!(ChartRender::from_name("png").is_none());
        for name in ChartColor::NAMES {
            let parsed = ChartColor::from_name(name).unwrap();
            assert_eq!(parsed.name(), *name);
            assert_eq!(parsed.to_string(), *name);
            assert_eq!(
                ChartColor::from_name(&name.to_ascii_uppercase()),
                Some(parsed)
            );
        }
        assert!(ChartColor::from_name("always").is_none());
        for name in ChartCharset::NAMES {
            let parsed = ChartCharset::from_name(name).unwrap();
            assert_eq!(parsed.name(), *name);
            assert_eq!(parsed.to_string(), *name);
            assert_eq!(
                ChartCharset::from_name(&name.to_ascii_uppercase()),
                Some(parsed)
            );
        }
        assert!(ChartCharset::from_name("latin1").is_none());
    }
}
