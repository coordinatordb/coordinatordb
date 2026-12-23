/*! Built-in format metadata and input resolution shared by sources, protocols, and introspection. */

use coordinator_types::{Error, ErrorCode, Result};

/** The source operations an input format needs. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessKind {
    Sequential,
    RandomAccess,
}

/** The decoder family selected above the shared metadata crate. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputKind {
    Rows {
        family: FormatFamily,
        header: HeaderMode,
    },
    BinaryBlocks,
    Npy,
    Arrow,
    Parquet,
    Xlsx,
}

/** The record grammar and typed decoder used by an input format. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatFamily {
    SqlValues,
    Csv,
    Tsv,
    JsonLines,
    BinaryRows,
    MessagePack,
    Protobuf,
    Regexp,
}

/** Optional records consumed before data rows. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderMode {
    None,
    Names,
    NamesAndTypes,
}

/** The decoder properties of a format that accepts input. */
#[derive(Clone, Copy, Debug)]
struct InputDefinition {
    kind: InputKind,
    access: AccessKind,
}

/**
 * One built-in format and the capabilities `system.data_formats` publishes.
 *
 * Input and output availability describe the user-facing formats, not the native protocol's
 * internal RowBinary result encoding. Unsupported capabilities are false. Descriptions and examples use CoordinatorDB's own SQL entry points.
 */
#[derive(Debug)]
pub struct FormatInfo {
    pub name: &'static str,
    input: Option<InputDefinition>,
    pub is_output: bool,
    pub supports_parallel_parsing: bool,
    pub supports_parallel_formatting: bool,
    pub is_tty_friendly: bool,
    pub content_type: &'static str,
    pub supports_random_access: bool,
    pub has_schema_inference: bool,
    pub has_external_schema: bool,
    pub prefers_large_blocks: bool,
    pub supports_append: bool,
    pub supports_subsets_of_columns: bool,
    pub description: &'static str,
    pub examples: &'static str,
    pub introduced_in: &'static str,
    pub related: &'static [&'static str],
}

impl FormatInfo {
    const fn input(
        name: &'static str,
        family: FormatFamily,
        header: HeaderMode,
        has_schema_inference: bool,
        supports_subsets_of_columns: bool,
        description: &'static str,
        examples: &'static str,
    ) -> Self {
        Self {
            name,
            input: Some(InputDefinition {
                kind: InputKind::Rows { family, header },
                access: AccessKind::Sequential,
            }),
            is_output: false,
            supports_parallel_parsing: false,
            supports_parallel_formatting: false,
            is_tty_friendly: false,
            content_type: "",
            supports_random_access: false,
            has_schema_inference,
            has_external_schema: false,
            prefers_large_blocks: false,
            supports_append: false,
            supports_subsets_of_columns,
            description,
            examples,
            introduced_in: "",
            related: &[],
        }
    }

    const fn output(
        name: &'static str,
        content_type: &'static str,
        description: &'static str,
        examples: &'static str,
    ) -> Self {
        Self {
            name,
            input: None,
            is_output: true,
            supports_parallel_parsing: false,
            supports_parallel_formatting: false,
            is_tty_friendly: true,
            content_type,
            supports_random_access: false,
            has_schema_inference: false,
            has_external_schema: false,
            prefers_large_blocks: false,
            supports_append: true,
            supports_subsets_of_columns: false,
            description,
            examples,
            introduced_in: "",
            related: &[],
        }
    }

    const fn with_output(mut self, content_type: &'static str) -> Self {
        self.is_output = true;
        self.is_tty_friendly = true;
        self.content_type = content_type;
        self.supports_append = true;
        self
    }

    const fn with_non_tty_output(mut self, content_type: &'static str) -> Self {
        self.is_output = true;
        self.content_type = content_type;
        self.supports_append = true;
        self
    }

    const fn with_related(mut self, related: &'static [&'static str]) -> Self {
        self.related = related;
        self
    }

    /** Whether this format has a user-facing typed input decoder. */
    pub const fn is_input(&self) -> bool {
        self.input.is_some()
    }
}

pub static ARROW: FormatInfo = FormatInfo {
    name: "arrow_file",
    input: Some(InputDefinition {
        kind: InputKind::Arrow,
        access: AccessKind::RandomAccess,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/vnd.apache.arrow.file",
    supports_random_access: true,
    has_schema_inference: true,
    has_external_schema: false,
    prefers_large_blocks: true,
    supports_append: false,
    supports_subsets_of_columns: true,
    description: "A seekable Apache Arrow IPC file with a schema, record batches, and a footer.",
    examples: "SELECT * FROM file('rows.arrow', 'arrow_file');",
    introduced_in: "",
    related: &["arrow_stream"],
};

pub static ARROW_STREAM: FormatInfo = FormatInfo {
    name: "arrow_stream",
    input: Some(InputDefinition {
        kind: InputKind::Arrow,
        access: AccessKind::Sequential,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/vnd.apache.arrow.stream",
    supports_random_access: false,
    has_schema_inference: true,
    has_external_schema: false,
    prefers_large_blocks: true,
    supports_append: true,
    supports_subsets_of_columns: true,
    description: "An incremental Apache Arrow IPC stream of a schema and record batches.",
    examples: "SELECT * FROM file('rows.arrowstream', 'arrow_stream');",
    introduced_in: "",
    related: &["arrow_file"],
};

pub static CHART: FormatInfo = FormatInfo {
    name: "chart",
    input: None,
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: true,
    content_type: "image/svg+xml; charset=UTF-8",
    supports_random_access: false,
    has_schema_inference: false,
    has_external_schema: false,
    prefers_large_blocks: false,
    supports_append: false,
    supports_subsets_of_columns: false,
    description: "A rendered chart (line, area, stacked area, step, bar, stacked bar, scatter, bubble, histogram, boxplot, candlestick, heatmap, pie, donut, or sparkline) in terminal Unicode text or standalone SVG.",
    examples: "SELECT 1 AS x, 2 AS y FORMAT chart;",
    introduced_in: "",
    related: &[],
};

pub static CSV: FormatInfo = FormatInfo::input(
    "csv",
    FormatFamily::Csv,
    HeaderMode::None,
    true,
    false,
    "Comma-separated values without a header.",
    "SELECT * FROM format('csv', 'id UInt64', '1\\n2\\n');",
)
.with_non_tty_output("text/csv; charset=UTF-8; header=absent")
.with_related(&["csv_with_column_names", "csv_with_column_names_and_types"]);

pub static CSV_WITH_HEADER: FormatInfo = FormatInfo::input(
    "csv_with_column_names",
    FormatFamily::Csv,
    HeaderMode::Names,
    true,
    false,
    "Comma-separated values with one column-name header record.",
    "SELECT * FROM format('csv_with_column_names', 'id UInt64', 'id\\n1\\n');",
)
.with_non_tty_output("text/csv; charset=UTF-8; header=present")
.with_related(&["csv", "csv_with_column_names_and_types"]);

pub static CSV_WITH_TYPES: FormatInfo = FormatInfo::input(
    "csv_with_column_names_and_types",
    FormatFamily::Csv,
    HeaderMode::NamesAndTypes,
    true,
    false,
    "Comma-separated values with column-name and column-type header records.",
    "SELECT * FROM format('csv_with_column_names_and_types', 'id\\nUInt64\\n1\\n');",
)
.with_non_tty_output("text/csv; charset=UTF-8; header=present")
.with_related(&["csv", "csv_with_column_names"]);

pub static JSON_LINES: FormatInfo = FormatInfo::input(
    "json_lines",
    FormatFamily::JsonLines,
    HeaderMode::None,
    true,
    true,
    "One JSON object per row; omitted input fields receive their default values.",
    "SELECT * FROM format('json_lines', '{\"id\":1}');",
)
.with_output("application/x-ndjson; charset=UTF-8");

pub static MESSAGE_PACK: FormatInfo = FormatInfo::input(
    "message_pack",
    FormatFamily::MessagePack,
    HeaderMode::None,
    true,
    false,
    "One MessagePack array per row with typed scalar and nested values.",
    "SELECT * FROM format('message_pack', 'id UInt8', x'9101');",
)
.with_non_tty_output("application/octet-stream");

pub static BINARY_BLOCKS: FormatInfo = FormatInfo {
    name: "binary_column_blocks",
    input: Some(InputDefinition {
        kind: InputKind::BinaryBlocks,
        access: AccessKind::Sequential,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/octet-stream",
    supports_random_access: false,
    has_schema_inference: true,
    has_external_schema: false,
    prefers_large_blocks: true,
    supports_append: true,
    supports_subsets_of_columns: false,
    description: "A length-free sequence of self-describing, uncompressed columnar blocks.",
    examples: "SELECT * FROM file('rows.native', 'binary_column_blocks');",
    introduced_in: "",
    related: &["binary_rows"],
};

pub static NPY: FormatInfo = FormatInfo {
    name: "numpy",
    input: Some(InputDefinition {
        kind: InputKind::Npy,
        access: AccessKind::Sequential,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/octet-stream",
    supports_random_access: false,
    has_schema_inference: true,
    has_external_schema: false,
    prefers_large_blocks: false,
    supports_append: false,
    supports_subsets_of_columns: false,
    description: "One NumPy NPY array with numeric or Boolean values in one column.",
    examples: "SELECT * FROM file('array.npy', 'numpy');",
    introduced_in: "",
    related: &[],
};

pub static PARQUET: FormatInfo = FormatInfo {
    name: "parquet",
    input: Some(InputDefinition {
        kind: InputKind::Parquet,
        access: AccessKind::RandomAccess,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/vnd.apache.parquet",
    supports_random_access: true,
    has_schema_inference: true,
    has_external_schema: false,
    prefers_large_blocks: true,
    supports_append: false,
    supports_subsets_of_columns: true,
    description: "An Apache Parquet file with uncompressed, gzip, or zstd pages, projected row-group input, and bounded row-group output.",
    examples: "SELECT * FROM file('rows.parquet', 'parquet');",
    introduced_in: "",
    related: &["arrow_file", "arrow_stream"],
};

pub static TABLE: FormatInfo = FormatInfo::output(
    "table",
    "text/plain; charset=UTF-8",
    "A compact terminal table with column names and aligned values.",
    "SELECT 1 AS id FORMAT table;",
);

pub static PROTOBUF: FormatInfo = FormatInfo {
    name: "protobuf",
    input: Some(InputDefinition {
        kind: InputKind::Rows {
            family: FormatFamily::Protobuf,
            header: HeaderMode::None,
        },
        access: AccessKind::Sequential,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/octet-stream",
    supports_random_access: false,
    has_schema_inference: true,
    has_external_schema: true,
    prefers_large_blocks: false,
    supports_append: true,
    supports_subsets_of_columns: true,
    description: "Length-delimited Protocol Buffers messages using an external or generated schema.",
    examples: "SELECT * FROM file('events.pb', 'protobuf') SETTINGS protobuf_schema = 'event.proto:Event';",
    introduced_in: "",
    related: &[],
};

pub static REGEXP: FormatInfo = FormatInfo::input(
    "regexp",
    FormatFamily::Regexp,
    HeaderMode::None,
    false,
    false,
    "Lines matched by a regular expression whose captures are decoded with the selected escaping rule.",
    "SELECT * FROM format('regexp', 'id UInt64', 'id: 1\\n') SETTINGS regexp_pattern = 'id: (.*)';",
);

pub static BINARY_ROWS: FormatInfo = FormatInfo::input(
    "binary_rows",
    FormatFamily::BinaryRows,
    HeaderMode::None,
    false,
    false,
    "Binary values in row order without field delimiters or a header; requires an explicit structure.",
    "SELECT * FROM file('rows.bin', 'binary_rows', 'id UInt64');",
)
.with_related(&["binary_rows_with_column_names", "binary_rows_with_column_names_and_types"]);

pub static BINARY_ROWS_WITH_HEADER: FormatInfo = FormatInfo::input(
    "binary_rows_with_column_names",
    FormatFamily::BinaryRows,
    HeaderMode::Names,
    false,
    false,
    "binary_rows values preceded by a LEB128 column count and column names; requires an explicit structure.",
    "SELECT * FROM file('rows.bin', 'binary_rows_with_column_names', 'id UInt64');",
)
.with_non_tty_output("application/octet-stream")
.with_related(&["binary_rows", "binary_rows_with_column_names_and_types"]);

pub static BINARY_ROWS_WITH_TYPES: FormatInfo = FormatInfo::input(
    "binary_rows_with_column_names_and_types",
    FormatFamily::BinaryRows,
    HeaderMode::NamesAndTypes,
    true,
    false,
    "binary_rows values preceded by a LEB128 column count, column names, and textual type names.",
    "SELECT * FROM file('rows.bin', 'binary_rows_with_column_names_and_types');",
)
.with_non_tty_output("application/octet-stream")
.with_related(&["binary_rows", "binary_rows_with_column_names"]);

pub static TSV: FormatInfo = FormatInfo::input(
    "tsv",
    FormatFamily::Tsv,
    HeaderMode::None,
    true,
    false,
    "Escaped values separated by tabs and rows separated by newlines.",
    "SELECT * FROM format('tsv', 'id UInt64', '1\\n2\\n');",
)
.with_output("text/tab-separated-values; charset=UTF-8")
.with_related(&["tsv_with_column_names", "tsv_with_column_names_and_types"]);

pub static TSV_WITH_HEADER: FormatInfo = FormatInfo::input(
    "tsv_with_column_names",
    FormatFamily::Tsv,
    HeaderMode::Names,
    true,
    false,
    "Escaped tab-separated values with one column-name header record.",
    "SELECT * FROM format('tsv_with_column_names', 'id\\n1\\n');",
)
.with_non_tty_output("text/tab-separated-values; charset=UTF-8; header=present")
.with_related(&["tsv", "tsv_with_column_names_and_types"]);

pub static TSV_WITH_TYPES: FormatInfo = FormatInfo::input(
    "tsv_with_column_names_and_types",
    FormatFamily::Tsv,
    HeaderMode::NamesAndTypes,
    true,
    false,
    "Escaped tab-separated values with column-name and column-type header records.",
    "SELECT * FROM format('tsv_with_column_names_and_types', 'id\\nUInt64\\n1\\n');",
)
.with_non_tty_output("text/tab-separated-values; charset=UTF-8; header=present")
.with_related(&["tsv", "tsv_with_column_names"]);

pub static SQL_VALUES: FormatInfo = FormatInfo::input(
    "sql_values",
    FormatFamily::SqlValues,
    HeaderMode::None,
    true,
    false,
    "Constant SQL expressions grouped into parenthesized rows.",
    "SELECT * FROM format('sql_values', 'id UInt64', '(1),(2)');",
);

pub static RECORDS: FormatInfo = FormatInfo::output(
    "one_field_per_line",
    "text/plain; charset=UTF-8",
    "One labelled record per row, with every value on a separate line.",
    "SELECT 1 AS id FORMAT one_field_per_line;",
);

pub static XLSX: FormatInfo = FormatInfo {
    name: "xlsx",
    input: Some(InputDefinition {
        kind: InputKind::Xlsx,
        access: AccessKind::RandomAccess,
    }),
    is_output: true,
    supports_parallel_parsing: false,
    supports_parallel_formatting: false,
    is_tty_friendly: false,
    content_type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    supports_random_access: true,
    has_schema_inference: true,
    has_external_schema: false,
    prefers_large_blocks: false,
    supports_append: false,
    supports_subsets_of_columns: true,
    description: "An Excel Open XML workbook (.xlsx) with streaming worksheet decoding and workbook export.",
    examples: "SELECT * FROM file('report.xlsx', 'xlsx');",
    introduced_in: "",
    related: &["csv", "csv_with_column_names"],
};

/** Every user-facing built-in format in bytewise name order. */
pub static FORMATS: &[&FormatInfo] = &[
    &ARROW,
    &ARROW_STREAM,
    &BINARY_BLOCKS,
    &BINARY_ROWS,
    &BINARY_ROWS_WITH_HEADER,
    &BINARY_ROWS_WITH_TYPES,
    &CHART,
    &CSV,
    &CSV_WITH_HEADER,
    &CSV_WITH_TYPES,
    &JSON_LINES,
    &MESSAGE_PACK,
    &NPY,
    &RECORDS,
    &PARQUET,
    &PROTOBUF,
    &REGEXP,
    &SQL_VALUES,
    &TABLE,
    &TSV,
    &TSV_WITH_HEADER,
    &TSV_WITH_TYPES,
    &XLSX,
];

/** One case-insensitively resolved input format. */
#[derive(Clone, Copy, Debug)]
pub struct InputFormat {
    name: &'static str,
    kind: InputKind,
    access: AccessKind,
}

impl InputFormat {
    const fn new(name: &'static str, kind: InputKind, access: AccessKind) -> Self {
        Self { name, kind, access }
    }

    /** Resolve a built-in input name once, before reading any records. */
    pub fn resolve(name: &str) -> Result<Self> {
        FORMATS
            .iter()
            .find(|info| info.is_input() && name.eq_ignore_ascii_case(info.name))
            .map(|info| {
                let input = info.input.expect("input availability was checked");
                Self::new(info.name, input.kind, input.access)
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!("Unsupported table-function format {name}"),
                )
            })
    }

    /** Infer a format from the suffix left after removing a compression suffix. */
    pub fn for_path(path: &str) -> Result<Self> {
        let path = crate::compression::without_compression_suffix(path);
        let extension = path.rsplit('/').next().unwrap_or(path);
        let extension = extension
            .rsplit_once('.')
            .map(|(_, extension)| extension)
            .unwrap_or_default();
        let format = match extension.to_ascii_lowercase().as_str() {
            "arrow" => Self::resolve("arrow_file"),
            "arrowstream" => Self::resolve("arrow_stream"),
            "csv" => Self::resolve("csv"),
            "tsv" | "tab" => Self::resolve("tsv"),
            "values" => Self::resolve("sql_values"),
            "json" | "jsonl" | "ndjson" => Self::resolve("json_lines"),
            "native" => Self::resolve("binary_column_blocks"),
            "msgpk" | "msgpack" => Self::resolve("message_pack"),
            "npy" => Self::resolve("numpy"),
            "parquet" => Self::resolve("parquet"),
            "pb" | "protobuf" => Self::resolve("protobuf"),
            "bin" | "rowbinary" => Self::resolve("binary_rows"),
            "xlsx" => Self::resolve("xlsx"),
            _ => Err(Error::new(
                ErrorCode::InvalidArgument,
                "Cannot infer the file format; pass it explicitly",
            )),
        }?;
        Ok(format)
    }

    /** Bind the format-specific typed decoder for one frozen schema. */
    pub fn decoder(
        self,
        schema: crate::input::InputSchema,
        config: crate::input::InputConfig,
        options: &crate::options::FormatOptions,
    ) -> Result<crate::input::InputDecoder> {
        crate::input::bind_decoder(self, schema, config, options)
    }

    /** Run the format-specific bounded schema-inference entry point. */
    pub fn infer_schema(
        self,
        reader: &mut dyn std::io::Read,
        config: crate::input::InputConfig,
        options: &crate::options::FormatOptions,
    ) -> Result<crate::input::InputSchema> {
        crate::input::infer_schema_with_options(self, reader, config, options)
    }

    pub fn name(self) -> &'static str {
        self.name
    }

    pub fn kind(self) -> InputKind {
        self.kind
    }

    pub fn access(self) -> AccessKind {
        self.access
    }

    /** Whether native INSERT sends raw bytes instead of framed text records. */
    pub fn uses_binary_input(self) -> bool {
        matches!(
            self.kind,
            InputKind::BinaryBlocks
                | InputKind::Npy
                | InputKind::Arrow
                | InputKind::Parquet
                | InputKind::Xlsx
                | InputKind::Rows {
                    family: FormatFamily::BinaryRows
                        | FormatFamily::MessagePack
                        | FormatFamily::Protobuf,
                    ..
                }
        )
    }

    pub fn family(self) -> FormatFamily {
        match self.kind {
            InputKind::Rows { family, .. } => family,
            _ => unreachable!("non-row input has no record family"),
        }
    }

    pub fn header(self) -> HeaderMode {
        match self.kind {
            InputKind::Rows { header, .. } => header,
            _ => unreachable!("non-row input has no record header"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_names_headers_and_compound_suffixes() {
        let csv = InputFormat::resolve("csv_with_column_names").unwrap();
        assert_eq!(csv.name(), "csv_with_column_names");
        assert_eq!(csv.header(), HeaderMode::Names);
        assert_eq!(InputFormat::resolve("tsv").unwrap().name(), "tsv");
        assert_eq!(
            InputFormat::for_path("events.csv.gz").unwrap().name(),
            "csv"
        );
        assert_eq!(
            InputFormat::for_path("events.jsonl.zst").unwrap().name(),
            "json_lines"
        );
        assert_eq!(InputFormat::for_path("events.tsv").unwrap().name(), "tsv");
        assert_eq!(
            InputFormat::for_path("events.native").unwrap().name(),
            "binary_column_blocks"
        );
        assert_eq!(InputFormat::for_path("events.npy").unwrap().name(), "numpy");
        assert_eq!(
            InputFormat::for_path("events.arrow").unwrap().name(),
            "arrow_file"
        );
        assert_eq!(
            InputFormat::for_path("events.arrowstream.zst")
                .unwrap()
                .name(),
            "arrow_stream"
        );
        assert_eq!(
            InputFormat::for_path("events.parquet").unwrap().name(),
            "parquet"
        );
        assert_eq!(
            InputFormat::resolve("parquet").unwrap().access(),
            AccessKind::RandomAccess
        );
    }

    #[test]
    fn catalog_names_are_unique_and_resolution_matches_availability() {
        assert_eq!(
            FORMATS.iter().map(|info| info.name).collect::<Vec<_>>(),
            [
                "arrow_file",
                "arrow_stream",
                "binary_column_blocks",
                "binary_rows",
                "binary_rows_with_column_names",
                "binary_rows_with_column_names_and_types",
                "chart",
                "csv",
                "csv_with_column_names",
                "csv_with_column_names_and_types",
                "json_lines",
                "message_pack",
                "numpy",
                "one_field_per_line",
                "parquet",
                "protobuf",
                "regexp",
                "sql_values",
                "table",
                "tsv",
                "tsv_with_column_names",
                "tsv_with_column_names_and_types",
                "xlsx",
            ]
        );
        assert!(FORMATS.windows(2).all(|pair| pair[0].name < pair[1].name));
        for (index, info) in FORMATS.iter().enumerate() {
            assert!(FORMATS[..index].iter().all(|other| other.name != info.name));
            assert_eq!(InputFormat::resolve(info.name).is_ok(), info.is_input());
            assert_eq!(
                InputFormat::resolve(&info.name.to_ascii_uppercase()).is_ok(),
                info.is_input()
            );
            for related in info.related {
                assert_ne!(*related, info.name);
                assert!(FORMATS.iter().any(|candidate| candidate.name == *related));
            }
            assert_eq!(info.content_type.is_empty(), !info.is_output);
            let non_terminal_output = info.is_output
                && (info.input.is_some_and(|input| {
                    matches!(
                        input.kind,
                        InputKind::BinaryBlocks
                            | InputKind::Npy
                            | InputKind::Arrow
                            | InputKind::Parquet
                            | InputKind::Xlsx
                            | InputKind::Rows {
                                family: FormatFamily::BinaryRows
                                    | FormatFamily::MessagePack
                                    | FormatFamily::Protobuf,
                                ..
                            }
                    )
                }) || matches!(
                    info.name,
                    "csv"
                        | "csv_with_column_names"
                        | "csv_with_column_names_and_types"
                        | "tsv_with_column_names"
                        | "tsv_with_column_names_and_types"
                ));
            assert_eq!(info.is_tty_friendly, info.is_output && !non_terminal_output);
            assert_eq!(
                info.supports_append,
                info.is_output
                    && !matches!(
                        info.name,
                        "arrow_file" | "chart" | "numpy" | "parquet" | "xlsx"
                    )
            );
            assert!(!info.supports_parallel_parsing);
            assert!(!info.supports_parallel_formatting);
            if let Some(input) = info.input {
                assert_eq!(
                    info.supports_random_access,
                    input.access == AccessKind::RandomAccess
                );
                assert!(matches!(
                    input.kind,
                    InputKind::Rows { .. }
                        | InputKind::BinaryBlocks
                        | InputKind::Npy
                        | InputKind::Arrow
                        | InputKind::Parquet
                        | InputKind::Xlsx
                ));
            } else {
                assert!(!info.supports_random_access);
            }
            assert_eq!(info.has_external_schema, info.name == "protobuf");
            assert_eq!(
                info.prefers_large_blocks,
                matches!(
                    info.name,
                    "arrow_file" | "arrow_stream" | "binary_column_blocks" | "parquet"
                )
            );
        }
        assert_eq!(InputFormat::resolve("csv").unwrap().name(), "csv");
        assert!(InputFormat::resolve("table").is_err());
    }

    #[test]
    fn removed_names_are_rejected_without_aliases() {
        for name in [
            "Arrow",
            "ArrowStream",
            "BinaryBlocks",
            "BinaryRows",
            "BinaryRowsWithHeader",
            "BinaryRowsWithTypes",
            "CSVWithHeader",
            "CSVWithTypes",
            "JSONLines",
            "MessagePack",
            "Npy",
            "Records",
            "SQLValues",
            "TSVWithHeader",
            "TSVWithTypes",
            "Native",
            "MsgPack",
            "JSONEachRow",
            "CSVWithNames",
            "CSVWithNamesAndTypes",
            "TabSeparated",
            "TabSeparatedWithNames",
            "TabSeparatedWithNamesAndTypes",
            "RowBinary",
            "RowBinaryWithNames",
            "RowBinaryWithNamesAndTypes",
            "Values",
            "PrettyCompact",
            "Vertical",
        ] {
            for spelling in [
                name.to_owned(),
                name.to_ascii_lowercase(),
                name.to_ascii_uppercase(),
            ] {
                let error = InputFormat::resolve(&spelling).unwrap_err();
                assert_eq!(
                    error.error_code(),
                    ErrorCode::UnsupportedFeature,
                    "{spelling}"
                );
            }
        }
    }

    #[test]
    fn original_file_extensions_resolve_to_canonical_names() {
        for (extension, name) in [
            ("arrow", "arrow_file"),
            ("arrowstream", "arrow_stream"),
            ("csv", "csv"),
            ("tsv", "tsv"),
            ("tab", "tsv"),
            ("values", "sql_values"),
            ("json", "json_lines"),
            ("jsonl", "json_lines"),
            ("ndjson", "json_lines"),
            ("native", "binary_column_blocks"),
            ("msgpk", "message_pack"),
            ("msgpack", "message_pack"),
            ("npy", "numpy"),
            ("parquet", "parquet"),
            ("pb", "protobuf"),
            ("protobuf", "protobuf"),
            ("bin", "binary_rows"),
            ("rowbinary", "binary_rows"),
            ("xlsx", "xlsx"),
        ] {
            for suffix in ["", ".gz", ".zst"] {
                let path = format!("rows.{}{suffix}", extension.to_ascii_uppercase());
                assert_eq!(InputFormat::for_path(&path).unwrap().name(), name, "{path}");
            }
        }
    }
}
