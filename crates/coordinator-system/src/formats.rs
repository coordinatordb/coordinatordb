/*! The built-in input and output format catalog. */

use coordinator_fileformat::format::{FORMATS, FormatInfo};
use coordinator_types::{Result, Row};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, strings};

/** `system.data_formats` schema. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("format_name", "String", "Format name."),
    SystemColumn::new(
        "supports_input",
        "UInt8",
        "Flag that indicates whether the format is suitable for data input.",
    ),
    SystemColumn::new(
        "supports_output",
        "UInt8",
        "Flag that indicates whether the format is suitable for data output.",
    ),
    SystemColumn::new(
        "parallel_input",
        "UInt8",
        "Flag that indicates whether the format supports parallel parsing.",
    ),
    SystemColumn::new(
        "parallel_output",
        "UInt8",
        "Flag that indicates whether the format supports parallel formatting.",
    ),
    SystemColumn::new(
        "terminal_friendly",
        "UInt8",
        "Flag that indicates whether the format usually displays fine in the terminal. For other formats, CLI rejects output unless stdout is redirected.",
    ),
    SystemColumn::new(
        "media_type",
        "String",
        "HTTP Content-Type corresponding to the output format. May depend on the current format settings.",
    ),
    SystemColumn::new(
        "supports_random_reads",
        "UInt8",
        "Flag that indicates whether the format supports random access in the input.",
    ),
    SystemColumn::new(
        "infers_schema",
        "UInt8",
        "The format can dynamically determine the schema from the data (either from embedded header/metadata or from the piece of data).",
    ),
    SystemColumn::new(
        "supports_predefined_schema",
        "UInt8",
        "The format either has a fixed schema or accepts a predefined schema in its own format.",
    ),
    SystemColumn::new(
        "large_blocks_preferred",
        "UInt8",
        "The format will write larger blocks into output and generate larger blocks on input.",
    ),
    SystemColumn::new(
        "allows_file_append",
        "UInt8",
        "It's possible to append into a single file with this format.",
    ),
    SystemColumn::new(
        "accepts_omitted_columns",
        "UInt8",
        "The input format can recognize when certain columns are omitted.",
    ),
    SystemColumn::new(
        "summary",
        "String",
        "A high-level description of what the format is.",
    ),
    SystemColumn::new("usage_examples", "String", "Usage examples."),
    SystemColumn::new(
        "first_catalog_version",
        "String",
        "Reference catalog version in which the format was first introduced, in major.minor form; not a CoordinatorDB release.",
    ),
    SystemColumn::new(
        "related_formats",
        "Array(String)",
        "The names of related formats.",
    ),
];

const NAME: usize = column_position(COLUMNS, "format_name");

/** `system.data_formats`, computed from the metadata shared with format resolution and the CLI. */
pub(crate) struct Formats;

impl SystemTable for Formats {
    fn name(&self) -> &'static str {
        "data_formats"
    }

    fn engine(&self) -> &'static str {
        "SystemFormats"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of all the formats along with flags whether a format is suitable for input/output or whether it supports parallelization."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[NAME]
    }

    fn objects<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(FORMATS
            .iter()
            .filter(|format| filter.allows(NAME, format.name.as_bytes()))
            .map(|format| Object::Format(format))
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Format(format) = object else {
            return Ok(());
        };
        out.push(row(format, need));
        Ok(())
    }
}

/** Materialize one metadata row only for columns the query actually reads. */
fn row(format: &'static FormatInfo, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(format.name))
        .put(|| flag(format.is_input()))
        .put(|| flag(format.is_output))
        .put(|| flag(format.supports_parallel_parsing))
        .put(|| flag(format.supports_parallel_formatting))
        .put(|| flag(format.is_tty_friendly))
        .put(|| string(format.content_type))
        .put(|| flag(format.supports_random_access))
        .put(|| flag(format.has_schema_inference))
        .put(|| flag(format.has_external_schema))
        .put(|| flag(format.prefers_large_blocks))
        .put(|| flag(format.supports_append))
        .put(|| flag(format.supports_subsets_of_columns))
        .put(|| string(format.description))
        .put(|| string(format.examples))
        .put(|| string(format.introduced_in))
        .put(|| strings(format.related.iter().copied()));
    row.finish()
}
