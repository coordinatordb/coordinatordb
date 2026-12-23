/*!
 * Core chart data model, schema column-role inference, row ingestion, and resource
 * limits for the `chart` output format.
 *
 * [`ChartCollector`] validates format options against the result schema, streams
 * [`OutputBatch`] slices while enforcing configured row and cardinality limits, and
 * finalizes a self-contained [`ChartModel`] that both text and SVG renderers consume.
 */

use std::collections::{HashMap, HashSet};

use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::options::{ChartColor, ChartKind, ChartRender, FormatOptions};
use coordinator_fileformat::output::OutputBatch;
use coordinator_types::time::{SECONDS_PER_DAY, ticks_per_second};
use coordinator_types::{
    DataType, Error, ErrorCode, Result, TextStyle, Value, decimal_to_f64, write_text,
};

use super::ticks::HeatmapAxisBins;

/** Maximum distinct series allowed in a standard chart or heatmap. */
pub const MAX_SERIES: usize = 100;
/** Maximum total bars allowed in a bar chart. */
pub const MAX_BARS: usize = 10_000;
/** Maximum distinct categorical Y rows allowed in a heatmap. */
pub const MAX_HEATMAP_CATEGORY_ROWS: usize = 1_000;
/** Maximum finite coordinate or value magnitude accepted into a chart. */
pub const MAX_MAGNITUDE: f64 = 1e300;
/** Default SVG canvas width in pixels when `chart_svg_width = 0`. */
pub const DEFAULT_SVG_WIDTH: usize = 800;
/** Default SVG canvas height in pixels when `chart_svg_height = 0`. */
pub const DEFAULT_SVG_HEIGHT: usize = 400;
/** Default text chart width in columns when `chart_text_cols = 0` and terminal size is unknown. */
pub const DEFAULT_TEXT_COLS: usize = 80;
/** Default text chart height in rows when `chart_text_rows = 0` and terminal size is unknown. */
pub const DEFAULT_TEXT_ROWS: usize = 24;

/** Destination terminal capabilities used to resolve `auto` chart settings. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TerminalContext {
    /** True when the output sink is attached to an interactive terminal. */
    pub is_terminal: bool,
    /** Terminal width in character cells, when known. */
    pub cols: Option<usize>,
    /** Terminal height in character cells, when known. */
    pub rows: Option<usize>,
}

/** Semantic kind of the horizontal (X) axis. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XAxisKind {
    /** Unix timestamp in seconds; `date_only` is true for `Date` and `Date32`. */
    Time { date_only: bool },
    /** Continuous or discrete numeric axis. */
    Numeric,
    /** Ordered categorical axis indexed `0..categories.len()`. */
    Category,
}

/** Concrete chart kind after resolving [`ChartKind::Auto`]. */
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedKind {
    Line,
    Bar,
    Scatter,
    Heatmap,
}

/** Concrete output renderer after resolving [`ChartRender::Auto`]. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedRender {
    Text,
    Svg,
}

/** Standard (non-heatmap) chart geometry. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StandardKind {
    Line,
    Bar,
    Scatter,
}

/** One named data series of `(x, y)` pairs. */
#[derive(Clone, Debug, PartialEq)]
pub struct SeriesData {
    /** Legend label for this series. */
    pub name: String,
    /**
     * Plottable `(x, y)` points.
     *
     * For [`XAxisKind::Category`], `x` is the category index as `f64`. For
     * [`XAxisKind::Time`], `x` is Unix seconds as `f64`.
     */
    pub points: Vec<(f64, f64)>,
}

/** Finalized data for a line, bar, or scatter chart. */
#[derive(Clone, Debug, PartialEq)]
pub struct StandardChart {
    pub kind: StandardKind,
    pub x_kind: XAxisKind,
    pub x_label: String,
    /** Single Y column name, or empty when multiple Y columns are distinguished by the legend. */
    pub y_label: String,
    /** Category labels in first-seen result order when `x_kind == XAxisKind::Category`. */
    pub categories: Vec<String>,
    pub series: Vec<SeriesData>,
}

impl StandardChart {
    /** Minimum and maximum X coordinate across all series, or `None` if empty. */
    pub fn x_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for s in &self.series {
            for &(x, _) in &s.points {
                if x < min {
                    min = x;
                }
                if x > max {
                    max = x;
                }
            }
        }
        (min <= max).then_some((min, max))
    }

    /** Minimum and maximum Y coordinate across all series, or `None` if empty. */
    pub fn y_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for s in &self.series {
            for &(_, y) in &s.points {
                if y < min {
                    min = y;
                }
                if y > max {
                    max = y;
                }
            }
        }
        (min <= max).then_some((min, max))
    }
}

/** Vertical (Y) axis layout of a finalized heatmap. */
#[derive(Clone, Debug, PartialEq)]
pub enum HeatmapYAxis {
    /** No Y column: render a single horizontal density/value stripe along X. */
    SingleStripe,
    /** Numeric or time Y axis with observed data bounds. */
    Numeric {
        label: String,
        min: f64,
        max: f64,
        is_time: bool,
        date_only: bool,
    },
    /** Categorical Y axis with row labels in first-seen result order. */
    Category {
        label: String,
        categories: Vec<String>,
    },
}

/** Per-sample Y coordinate matching [`HeatmapYAxis`]. */
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum HeatmapYVal {
    /** Used with [`HeatmapYAxis::SingleStripe`]. */
    None,
    /** Numeric value or Unix seconds, used with [`HeatmapYAxis::Numeric`]. */
    Numeric(f64),
    /** Category index into [`HeatmapYAxis::Category::categories`]. */
    Category(usize),
}

/** One validated heatmap sample prior to renderer-specific binning. */
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HeatmapSample {
    pub x: f64,
    pub y: HeatmapYVal,
    pub series_idx: usize,
    pub weight: f64,
}

/** Binned 2D heatmap grid ready for rendering to text cells or SVG tiles. */
#[derive(Clone, Debug, PartialEq)]
pub struct BinnedHeatmap {
    pub x_bins: HeatmapAxisBins,
    /** Present when the heatmap's Y axis is [`HeatmapYAxis::Numeric`]. */
    pub y_bins: Option<HeatmapAxisBins>,
    /** Number of horizontal tiles (`x_bins.count`). */
    pub x_count: usize,
    /** Number of vertical tiles (1 for single stripe, category count, or `y_bins.count`). */
    pub y_count: usize,
    /** Number of distinct series stored per tile. */
    pub series_count: usize,
    /** Row-major flat buffer: `cells[(y * x_count + x) * series_count + series_idx]`. */
    pub cells: Vec<f64>,
    /** Largest summed cell weight across all `(x, y)` tiles. */
    pub max_cell_total: f64,
}

impl BinnedHeatmap {
    /** Weight accumulated in tile `(x_bin, y_bin)` for `series_idx`. */
    pub fn cell(&self, x_bin: usize, y_bin: usize, series_idx: usize) -> f64 {
        let offset = (y_bin * self.x_count + x_bin) * self.series_count + series_idx;
        self.cells.get(offset).copied().unwrap_or(0.0)
    }

    /** Summed weight across all series in tile `(x_bin, y_bin)`. */
    pub fn cell_total(&self, x_bin: usize, y_bin: usize) -> f64 {
        let base = (y_bin * self.x_count + x_bin) * self.series_count;
        self.cells
            .get(base..base + self.series_count)
            .map_or(0.0, |slice| slice.iter().sum())
    }
}

/** Finalized data for a heatmap chart. */
#[derive(Clone, Debug, PartialEq)]
pub struct HeatmapChart {
    /** Always [`XAxisKind::Numeric`] or [`XAxisKind::Time`]. */
    pub x_kind: XAxisKind,
    pub x_label: String,
    pub y_axis: HeatmapYAxis,
    /** Single value column name, `"count"` when counting rows, or empty for multi-value legend. */
    pub value_label: String,
    /** One name for single-series heatmaps, multiple names for multi-series color mixing. */
    pub series_names: Vec<String>,
    /** Raw validated samples so each renderer can bin to its exact target tile dimensions. */
    pub samples: Vec<HeatmapSample>,
}

impl HeatmapChart {
    /**
     * Bin all samples into a 2D grid targeting at most `max_x_bins` columns and
     * `max_y_bins` numeric Y rows.
     */
    pub fn bin(&self, max_x_bins: usize, max_y_bins: usize) -> BinnedHeatmap {
        let (x_is_time, x_date_only) = match self.x_kind {
            XAxisKind::Time { date_only } => (true, date_only),
            _ => (false, false),
        };
        let x_values: Vec<f64> = self.samples.iter().map(|s| s.x).collect();
        let x_bins = HeatmapAxisBins::from_values(&x_values, max_x_bins, x_is_time, x_date_only);
        let x_count = x_bins.count;

        let (y_bins, y_count) = match &self.y_axis {
            HeatmapYAxis::SingleStripe => (None, 1),
            HeatmapYAxis::Category { categories, .. } => (None, categories.len().max(1)),
            HeatmapYAxis::Numeric {
                is_time, date_only, ..
            } => {
                let y_values: Vec<f64> = self
                    .samples
                    .iter()
                    .filter_map(|s| match s.y {
                        HeatmapYVal::Numeric(v) => Some(v),
                        _ => None,
                    })
                    .collect();
                let bins =
                    HeatmapAxisBins::from_values(&y_values, max_y_bins, *is_time, *date_only);
                let count = bins.count;
                (Some(bins), count)
            }
        };

        let series_count = self.series_names.len().max(1);
        let mut cells = vec![0.0_f64; x_count * y_count * series_count];
        for sample in &self.samples {
            let xb = x_bins.bin_index(sample.x);
            let yb = match (&y_bins, sample.y) {
                (Some(bins), HeatmapYVal::Numeric(v)) => bins.bin_index(v),
                (None, HeatmapYVal::Category(idx)) => idx.min(y_count - 1),
                _ => 0,
            };
            let s_idx = sample.series_idx.min(series_count - 1);
            let offset = (yb * x_count + xb) * series_count + s_idx;
            cells[offset] += sample.weight;
        }

        let mut max_cell_total = 0.0_f64;
        for tile in cells.chunks_exact(series_count) {
            let total: f64 = tile.iter().sum();
            if total > max_cell_total {
                max_cell_total = total;
            }
        }

        BinnedHeatmap {
            x_bins,
            y_bins,
            x_count,
            y_count,
            series_count,
            cells,
            max_cell_total,
        }
    }
}

/** Variant payload of a finalized [`ChartModel`]. */
#[derive(Clone, Debug, PartialEq)]
pub enum ChartContent {
    Standard(StandardChart),
    Heatmap(HeatmapChart),
}

/** Self-contained intermediate representation consumed by both text and SVG renderers. */
#[derive(Clone, Debug, PartialEq)]
pub struct ChartModel {
    /** Optional heading from `chart_heading`. */
    pub heading: String,
    /** Whether renderers should display a series legend. */
    pub show_legend: bool,
    pub content: ChartContent,
}

#[cfg(test)]
impl ChartModel {
    /** Return the resolved concrete chart kind of this model. */
    pub fn resolved_kind(&self) -> ResolvedKind {
        match &self.content {
            ChartContent::Standard(std) => match std.kind {
                StandardKind::Line => ResolvedKind::Line,
                StandardKind::Bar => ResolvedKind::Bar,
                StandardKind::Scatter => ResolvedKind::Scatter,
            },
            ChartContent::Heatmap(_) => ResolvedKind::Heatmap,
        }
    }
}

/** Column-role kind for a heatmap's optional Y column. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeatmapYKind {
    Numeric { is_time: bool, date_only: bool },
    Category,
}

/** Validated column-role plan for a standard chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandardSpec {
    pub requested_kind: ChartKind,
    /** `None` when a single-column query uses synthetic 1-based row numbers for X. */
    pub x_col: Option<usize>,
    pub x_kind: XAxisKind,
    pub x_label: String,
    pub y_cols: Vec<usize>,
    pub series_col: Option<usize>,
    pub heading: String,
}

/** Validated column-role plan for a heatmap chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeatmapSpec {
    pub x_col: usize,
    pub x_kind: XAxisKind,
    pub x_label: String,
    pub y_col: Option<usize>,
    pub y_kind: Option<HeatmapYKind>,
    /** Empty when tiles count rows instead of summing value columns. */
    pub value_cols: Vec<usize>,
    pub series_col: Option<usize>,
    pub heading: String,
}

/** Validated column-role assignment inferred from a result schema and [`FormatOptions`]. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChartSpec {
    Standard(StandardSpec),
    Heatmap(HeatmapSpec),
}

impl ChartSpec {
    /**
     * Validate chart format options against `schema` and infer column roles.
     *
     * # Errors
     *
     * * `INVALID_ARGUMENT` - schema is empty, a named column does not exist or has an
     *   incompatible type, roles overlap, or multiple non-numeric columns leave the
     *   series role ambiguous.
     * * `SQL_LIMIT_EXCEEDED` - more than [`MAX_SERIES`] explicit Y/value columns were
     *   selected.
     */
    pub fn from_schema(schema: &[InputColumn], options: &FormatOptions) -> Result<Self> {
        if schema.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Chart output requires at least one result column",
            ));
        }
        match options.chart_kind {
            ChartKind::Heatmap => infer_heatmap_spec(schema, options).map(Self::Heatmap),
            _ => infer_standard_spec(schema, options).map(Self::Standard),
        }
    }
}

/** Resolve `options.chart_render` using the destination [`TerminalContext`]. */
pub fn resolve_render(options: &FormatOptions, ctx: TerminalContext) -> ResolvedRender {
    match options.chart_render {
        ChartRender::Auto => {
            if ctx.is_terminal {
                ResolvedRender::Text
            } else {
                ResolvedRender::Svg
            }
        }
        ChartRender::Text => ResolvedRender::Text,
        ChartRender::Svg => ResolvedRender::Svg,
    }
}

/** Resolve whether ANSI colors should be emitted for text charts. */
pub fn resolve_color(options: &FormatOptions, ctx: TerminalContext) -> bool {
    match options.chart_color {
        ChartColor::Auto => ctx.is_terminal,
        ChartColor::On => true,
        ChartColor::Off => false,
    }
}

/** Resolve SVG canvas `(width, height)` in pixels, applying defaults when set to `0`. */
pub fn resolve_svg_size(options: &FormatOptions) -> (usize, usize) {
    let width = if options.chart_svg_width == 0 {
        DEFAULT_SVG_WIDTH
    } else {
        usize::try_from(options.chart_svg_width).unwrap_or(DEFAULT_SVG_WIDTH)
    };
    let height = if options.chart_svg_height == 0 {
        DEFAULT_SVG_HEIGHT
    } else {
        usize::try_from(options.chart_svg_height).unwrap_or(DEFAULT_SVG_HEIGHT)
    };
    (width, height)
}

/**
 * Streaming collector that validates schema roles, ingests [`OutputBatch`] slices,
 * enforces row and cardinality limits, and builds a [`ChartModel`].
 */
#[derive(Debug)]
pub struct ChartCollector {
    schema: Vec<InputColumn>,
    spec: ChartSpec,
    max_chart_rows: u64,
    total_rows: u64,
    state: CollectorState,
    text_scratch: Vec<u8>,
}

#[derive(Debug)]
enum CollectorState {
    Standard(StandardState),
    Heatmap(HeatmapState),
}

#[derive(Debug)]
struct StandardSeriesAccum {
    name: String,
    points: Vec<(f64, f64)>,
    last_x: Option<f64>,
    sorted: bool,
}

#[derive(Debug)]
struct StandardState {
    categories: Vec<String>,
    category_map: HashMap<String, usize>,
    series: Vec<StandardSeriesAccum>,
    series_map: HashMap<String, usize>,
    /** Pre-allocated `(y_col_pos, value)` scratch buffer reused across rows. */
    valid_y_scratch: Vec<(usize, f64)>,
}

#[derive(Debug)]
struct HeatmapState {
    y_min: f64,
    y_max: f64,
    y_categories: Vec<String>,
    y_category_map: HashMap<String, usize>,
    series_names: Vec<String>,
    series_map: HashMap<String, usize>,
    samples: Vec<HeatmapSample>,
    valid_w_scratch: Vec<(usize, f64)>,
}

impl ChartCollector {
    /**
     * Create a new collector for `schema` and `options`.
     *
     * # Errors
     *
     * Returns any schema-validation error from [`ChartSpec::from_schema`].
     */
    pub fn new(schema: &[InputColumn], options: &FormatOptions) -> Result<Self> {
        let spec = ChartSpec::from_schema(schema, options)?;
        let state = match &spec {
            ChartSpec::Standard(std_spec) => {
                let mut series = Vec::new();
                if std_spec.series_col.is_none() {
                    for &col_idx in &std_spec.y_cols {
                        series.push(StandardSeriesAccum {
                            name: schema[col_idx].name.clone(),
                            points: Vec::new(),
                            last_x: None,
                            sorted: true,
                        });
                    }
                }
                CollectorState::Standard(StandardState {
                    categories: Vec::new(),
                    category_map: HashMap::new(),
                    series,
                    series_map: HashMap::new(),
                    valid_y_scratch: Vec::with_capacity(std_spec.y_cols.len()),
                })
            }
            ChartSpec::Heatmap(hm_spec) => {
                let mut series_names = Vec::new();
                if hm_spec.series_col.is_none() {
                    if hm_spec.value_cols.is_empty() {
                        series_names.push("count".to_owned());
                    } else {
                        for &col_idx in &hm_spec.value_cols {
                            series_names.push(schema[col_idx].name.clone());
                        }
                    }
                }
                CollectorState::Heatmap(HeatmapState {
                    y_min: f64::INFINITY,
                    y_max: f64::NEG_INFINITY,
                    y_categories: Vec::new(),
                    y_category_map: HashMap::new(),
                    series_names,
                    series_map: HashMap::new(),
                    samples: Vec::new(),
                    valid_w_scratch: Vec::with_capacity(hm_spec.value_cols.len().max(1)),
                })
            }
        };

        Ok(Self {
            schema: schema.to_vec(),
            spec,
            max_chart_rows: options.max_chart_rows,
            total_rows: 0,
            state,
            text_scratch: Vec::new(),
        })
    }

    /**
     * Ingest one borrowed result batch.
     *
     * Rows with `NULL`, `NaN`, infinite, or `|v| > 1e300` values on numeric/time X
     * are skipped, as are invalid Y values. A row with no remaining valid Y value
     * adds nothing (neither a new category nor a new series).
     *
     * # Errors
     *
     * * `COLUMN_COUNT_MISMATCH` - batch schema width differs from the collector schema.
     * * `SQL_LIMIT_EXCEEDED` - `max_chart_rows`, [`MAX_SERIES`], [`MAX_BARS`], or
     *   [`MAX_HEATMAP_CATEGORY_ROWS`] is exceeded.
     * * `INVALID_ARGUMENT` - a heatmap value column contains a negative number.
     */
    pub fn push_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        if batch.columns.len() != self.schema.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "Chart batch has {} columns, expected {}",
                    batch.columns.len(),
                    self.schema.len()
                ),
            ));
        }

        let new_total = self.total_rows.saturating_add(batch.rows.len() as u64);
        if self.max_chart_rows > 0 && new_total > self.max_chart_rows {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!(
                    "Chart input exceeds max_chart_rows ({})",
                    self.max_chart_rows
                ),
            ));
        }

        let start_row = self.total_rows;
        self.total_rows = new_total;

        match (&self.spec, &mut self.state) {
            (ChartSpec::Standard(spec), CollectorState::Standard(state)) => ingest_standard_batch(
                &self.schema,
                spec,
                state,
                &mut self.text_scratch,
                batch.rows,
                start_row,
            ),
            (ChartSpec::Heatmap(spec), CollectorState::Heatmap(state)) => ingest_heatmap_batch(
                &self.schema,
                spec,
                state,
                &mut self.text_scratch,
                batch.rows,
            ),
            _ => unreachable!("collector spec and state always match"),
        }
    }

    /**
     * Finalize ingested rows into a [`ChartModel`].
     *
     * Resolves [`ChartKind::Auto`], sums duplicate X entries for bar charts while
     * preserving order, and sorts points by X for numeric/time line charts.
     *
     * # Returns
     *
     * `Ok(None)` when zero plottable rows were ingested.
     *
     * # Errors
     *
     * * `SQL_LIMIT_EXCEEDED` - a bar chart exceeds [`MAX_BARS`].
     */
    pub fn finish(self) -> Result<Option<ChartModel>> {
        match (self.spec, self.state) {
            (ChartSpec::Standard(spec), CollectorState::Standard(state)) => {
                finish_standard(&self.schema, spec, state)
            }
            (ChartSpec::Heatmap(spec), CollectorState::Heatmap(state)) => {
                finish_heatmap(&self.schema, spec, state)
            }
            _ => unreachable!("collector spec and state always match"),
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Column-role inference                                                      */
/* -------------------------------------------------------------------------- */

fn infer_standard_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<StandardSpec> {
    if !options.chart_value_columns.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Setting 'chart_value_columns' is only valid when chart_kind = 'heatmap'",
        ));
    }

    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_series =
        parse_optional_column(schema, &options.chart_series_column, "chart_series_column")?;
    let explicit_y =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;

    for &y_idx in &explicit_y {
        if !is_numeric_type(&schema[y_idx].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Chart Y column '{}' must be numeric, got {}",
                    schema[y_idx].name, schema[y_idx].data_type
                ),
            ));
        }
    }
    if let (Some(x), Some(s)) = (explicit_x, explicit_series)
        && x == s
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Column '{}' cannot be both chart_x_column and chart_series_column",
                schema[x].name
            ),
        ));
    }
    if let Some(s) = explicit_series
        && explicit_y.contains(&s)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Column '{}' cannot be both chart_series_column and in chart_y_columns",
                schema[s].name
            ),
        ));
    }

    // 1-column query with no explicit X/series: synthetic 1-based row number on X.
    if schema.len() == 1 && explicit_x.is_none() && explicit_series.is_none() {
        if !is_numeric_type(&schema[0].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Single-column chart requires a numeric column, got '{}' ({})",
                    schema[0].name, schema[0].data_type
                ),
            ));
        }
        return Ok(StandardSpec {
            requested_kind: options.chart_kind,
            x_col: None,
            x_kind: XAxisKind::Numeric,
            x_label: String::new(),
            y_cols: vec![0],
            series_col: None,
            heading: options.chart_heading.clone(),
        });
    }

    let explicit_y_set: HashSet<usize> = explicit_y.iter().copied().collect();

    // Determine X column.
    let x_col = if let Some(x) = explicit_x {
        Some(x)
    } else {
        (0..schema.len()).find(|idx| !explicit_y_set.contains(idx) && explicit_series != Some(*idx))
    };

    // Determine series column.
    let series_col = if let Some(s) = explicit_series {
        Some(s)
    } else {
        let non_numeric: Vec<usize> = (0..schema.len())
            .filter(|&idx| {
                x_col != Some(idx)
                    && !explicit_y_set.contains(&idx)
                    && !is_numeric_type(&schema[idx].data_type)
            })
            .collect();
        match non_numeric.len() {
            0 => None,
            1 => Some(non_numeric[0]),
            _ => {
                let names = non_numeric
                    .iter()
                    .map(|&i| schema[i].name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "Ambiguous chart column roles: multiple non-numeric columns ({names}); \
                         specify chart_x_column, chart_y_columns, or chart_series_column"
                    ),
                ));
            }
        }
    };

    // Determine Y columns.
    let y_cols = if !explicit_y.is_empty() {
        explicit_y
    } else {
        (0..schema.len())
            .filter(|&idx| {
                x_col != Some(idx)
                    && series_col != Some(idx)
                    && is_numeric_type(&schema[idx].data_type)
            })
            .collect()
    };

    if y_cols.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Chart requires at least one numeric Y column; specify chart_y_columns or chart_x_column",
        ));
    }
    if series_col.is_none() && y_cols.len() > MAX_SERIES {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!(
                "Chart supports at most {MAX_SERIES} series, got {} Y columns",
                y_cols.len()
            ),
        ));
    }

    let (x_kind, x_label) = match x_col {
        Some(idx) => (
            classify_axis_kind(&schema[idx].data_type),
            schema[idx].name.clone(),
        ),
        None => (XAxisKind::Numeric, String::new()),
    };

    Ok(StandardSpec {
        requested_kind: options.chart_kind,
        x_col,
        x_kind,
        x_label,
        y_cols,
        series_col,
        heading: options.chart_heading.clone(),
    })
}

fn infer_heatmap_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<HeatmapSpec> {
    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_y_list =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;
    if explicit_y_list.len() > 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Heatmap supports at most one Y column in 'chart_y_columns'",
        ));
    }
    let explicit_y = explicit_y_list.first().copied();
    let explicit_values =
        parse_column_list_checked(schema, &options.chart_value_columns, "chart_value_columns")?;
    let explicit_series =
        parse_optional_column(schema, &options.chart_series_column, "chart_series_column")?;

    if let Some(x) = explicit_x
        && !is_numeric_or_time_type(&schema[x].data_type)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Heatmap X column '{}' must be numeric or date/time, got {}",
                schema[x].name, schema[x].data_type
            ),
        ));
    }
    for &v_idx in &explicit_values {
        if !is_numeric_type(&schema[v_idx].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Heatmap value column '{}' must be numeric, got {}",
                    schema[v_idx].name, schema[v_idx].data_type
                ),
            ));
        }
    }

    // Track explicitly claimed columns and reject overlapping explicit assignments.
    let mut claimed: HashSet<usize> = HashSet::new();
    let mut claim_explicit = |idx: usize, setting: &str| -> Result<()> {
        if !claimed.insert(idx) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Column '{}' is assigned to multiple heatmap roles (conflict in '{setting}')",
                    schema[idx].name
                ),
            ));
        }
        Ok(())
    };
    if let Some(x) = explicit_x {
        claim_explicit(x, "chart_x_column")?;
    }
    if let Some(y) = explicit_y {
        claim_explicit(y, "chart_y_columns")?;
    }
    for &v in &explicit_values {
        claim_explicit(v, "chart_value_columns")?;
    }
    if let Some(s) = explicit_series {
        claim_explicit(s, "chart_series_column")?;
    }

    // 1. X column: first unclaimed numeric or date/time column.
    let x_col = if let Some(x) = explicit_x {
        x
    } else {
        let found = (0..schema.len())
            .find(|idx| !claimed.contains(idx) && is_numeric_or_time_type(&schema[*idx].data_type))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "Heatmap requires a numeric or date/time X column; specify chart_x_column",
                )
            })?;
        claimed.insert(found);
        found
    };

    // 2. Y column: first remaining unclaimed column (optional -> SingleStripe).
    let y_col = if let Some(y) = explicit_y {
        Some(y)
    } else {
        let found = (0..schema.len()).find(|idx| !claimed.contains(idx));
        if let Some(idx) = found {
            claimed.insert(idx);
        }
        found
    };

    // 3. Value columns: all remaining unclaimed numeric columns (optional -> row count).
    let value_cols = if !explicit_values.is_empty() {
        explicit_values
    } else {
        let found: Vec<usize> = (0..schema.len())
            .filter(|idx| !claimed.contains(idx) && is_numeric_type(&schema[*idx].data_type))
            .collect();
        for &idx in &found {
            claimed.insert(idx);
        }
        found
    };

    // 4. Series column: remaining unclaimed non-numeric column (at most one).
    let series_col = if let Some(s) = explicit_series {
        Some(s)
    } else {
        let remaining: Vec<usize> = (0..schema.len())
            .filter(|idx| !claimed.contains(idx) && !is_numeric_type(&schema[*idx].data_type))
            .collect();
        match remaining.len() {
            0 => None,
            1 => Some(remaining[0]),
            _ => {
                let names = remaining
                    .iter()
                    .map(|&i| schema[i].name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "Ambiguous heatmap column roles: multiple non-numeric columns ({names}); \
                         specify chart_x_column, chart_y_columns, chart_value_columns, or chart_series_column"
                    ),
                ));
            }
        }
    };

    if series_col.is_none() && value_cols.len() > MAX_SERIES {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!(
                "Heatmap supports at most {MAX_SERIES} series, got {} value columns",
                value_cols.len()
            ),
        ));
    }

    let x_kind = classify_axis_kind(&schema[x_col].data_type);
    let y_kind = y_col.map(|idx| match classify_axis_kind(&schema[idx].data_type) {
        XAxisKind::Time { date_only } => HeatmapYKind::Numeric {
            is_time: true,
            date_only,
        },
        XAxisKind::Numeric => HeatmapYKind::Numeric {
            is_time: false,
            date_only: false,
        },
        XAxisKind::Category => HeatmapYKind::Category,
    });

    Ok(HeatmapSpec {
        x_col,
        x_kind,
        x_label: schema[x_col].name.clone(),
        y_col,
        y_kind,
        value_cols,
        series_col,
        heading: options.chart_heading.clone(),
    })
}

fn parse_optional_column(
    schema: &[InputColumn],
    raw: &str,
    setting: &str,
) -> Result<Option<usize>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    find_column(schema, trimmed, setting).map(Some)
}

fn parse_column_list_checked(
    schema: &[InputColumn],
    raw: &str,
    setting: &str,
) -> Result<Vec<usize>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut indices = Vec::new();
    let mut seen = HashSet::new();
    for part in trimmed.split(',').map(str::trim) {
        if part.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Chart setting '{setting}' contains an empty column name"),
            ));
        }
        let idx = find_column(schema, part, setting)?;
        if !seen.insert(idx) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Chart setting '{setting}' lists column '{part}' more than once"),
            ));
        }
        indices.push(idx);
    }
    Ok(indices)
}

fn find_column(schema: &[InputColumn], name: &str, setting: &str) -> Result<usize> {
    schema
        .iter()
        .position(|col| col.name == name)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Chart setting '{setting}' references unknown column '{name}'"),
            )
        })
}

/* -------------------------------------------------------------------------- */
/* Row ingestion & finalization                                               */
/* -------------------------------------------------------------------------- */

fn ingest_standard_batch(
    schema: &[InputColumn],
    spec: &StandardSpec,
    state: &mut StandardState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
    start_row: u64,
) -> Result<()> {
    let eager_bar_limit = spec.requested_kind == ChartKind::Bar
        || (spec.requested_kind == ChartKind::Auto && spec.x_kind == XAxisKind::Category);

    for (offset, row) in rows.iter().enumerate() {
        // 1. Validate numeric/time X before touching categories or series.
        let numeric_x = match (spec.x_col, spec.x_kind) {
            (None, _) => Some((start_row + offset as u64 + 1) as f64),
            (Some(x_idx), XAxisKind::Numeric) => {
                match value_to_f64(&schema[x_idx].data_type, &row[x_idx]) {
                    Some(v) => Some(v),
                    None => continue,
                }
            }
            (Some(x_idx), XAxisKind::Time { .. }) => {
                match time_to_secs(&schema[x_idx].data_type, &row[x_idx]) {
                    Some(v) => Some(v),
                    None => continue,
                }
            }
            (Some(_), XAxisKind::Category) => None,
        };

        // 2. Extract valid Y values; if none remain, skip row completely.
        state.valid_y_scratch.clear();
        for (y_pos, &y_idx) in spec.y_cols.iter().enumerate() {
            if let Some(y_val) = value_to_f64(&schema[y_idx].data_type, &row[y_idx]) {
                state.valid_y_scratch.push((y_pos, y_val));
            }
        }
        if state.valid_y_scratch.is_empty() {
            continue;
        }

        // 3. Resolve X coordinate (interning category only now that row has valid Y).
        let x_val = match numeric_x {
            Some(v) => v,
            None => {
                let x_idx = spec.x_col.expect("category X has a column");
                let cat = value_to_category(&schema[x_idx].data_type, &row[x_idx], text_scratch);
                let cat_idx = if let Some(&existing) = state.category_map.get(&cat) {
                    existing
                } else {
                    let next = state.categories.len();
                    if eager_bar_limit && next >= MAX_BARS {
                        return Err(Error::new(
                            ErrorCode::SqlLimitExceeded,
                            format!("Bar chart exceeds maximum of {MAX_BARS} bars"),
                        ));
                    }
                    state.categories.push(cat.clone());
                    state.category_map.insert(cat, next);
                    next
                };
                cat_idx as f64
            }
        };

        // 4. Resolve series and append points.
        let series_label = spec
            .series_col
            .map(|s_idx| value_to_category(&schema[s_idx].data_type, &row[s_idx], text_scratch));

        for &(y_pos, y_val) in &state.valid_y_scratch {
            let s_idx = match &series_label {
                None => y_pos,
                Some(label) => {
                    let full_name = if spec.y_cols.len() == 1 {
                        label.clone()
                    } else {
                        format!("{label} ({})", schema[spec.y_cols[y_pos]].name)
                    };
                    if let Some(&existing) = state.series_map.get(&full_name) {
                        existing
                    } else {
                        let next = state.series.len();
                        if next >= MAX_SERIES {
                            return Err(Error::new(
                                ErrorCode::SqlLimitExceeded,
                                format!("Chart exceeds maximum of {MAX_SERIES} series"),
                            ));
                        }
                        state.series.push(StandardSeriesAccum {
                            name: full_name.clone(),
                            points: Vec::new(),
                            last_x: None,
                            sorted: true,
                        });
                        state.series_map.insert(full_name, next);
                        next
                    }
                }
            };

            let acc = &mut state.series[s_idx];
            if let Some(prev_x) = acc.last_x
                && x_val < prev_x
            {
                acc.sorted = false;
            }
            acc.last_x = Some(x_val);
            acc.points.push((x_val, y_val));
        }
    }

    Ok(())
}

fn finish_standard(
    schema: &[InputColumn],
    spec: StandardSpec,
    state: StandardState,
) -> Result<Option<ChartModel>> {
    let mut non_empty: Vec<StandardSeriesAccum> = state
        .series
        .into_iter()
        .filter(|s| !s.points.is_empty())
        .collect();
    if non_empty.is_empty() {
        return Ok(None);
    }

    let kind = match spec.requested_kind {
        ChartKind::Line => StandardKind::Line,
        ChartKind::Bar => StandardKind::Bar,
        ChartKind::Scatter => StandardKind::Scatter,
        ChartKind::Auto => match spec.x_kind {
            XAxisKind::Time { .. } => StandardKind::Line,
            XAxisKind::Category => StandardKind::Bar,
            XAxisKind::Numeric => {
                if non_empty.iter().all(|s| s.sorted) {
                    StandardKind::Line
                } else {
                    StandardKind::Scatter
                }
            }
        },
        ChartKind::Heatmap => unreachable!("heatmap uses its own finish path"),
    };

    let series: Vec<SeriesData> = match kind {
        StandardKind::Bar => {
            if state.categories.len() > MAX_BARS {
                return Err(Error::new(
                    ErrorCode::SqlLimitExceeded,
                    format!("Bar chart exceeds maximum of {MAX_BARS} bars"),
                ));
            }
            let mut total_bars = 0usize;
            let mut out = Vec::with_capacity(non_empty.len());
            for acc in non_empty {
                let summed = sum_duplicate_bars(acc.points);
                total_bars = total_bars.saturating_add(summed.len());
                if total_bars > MAX_BARS {
                    return Err(Error::new(
                        ErrorCode::SqlLimitExceeded,
                        format!("Bar chart exceeds maximum of {MAX_BARS} bars"),
                    ));
                }
                out.push(SeriesData {
                    name: acc.name,
                    points: summed,
                });
            }
            out
        }
        StandardKind::Line => {
            let sort_by_x = matches!(spec.x_kind, XAxisKind::Numeric | XAxisKind::Time { .. });
            for acc in &mut non_empty {
                if sort_by_x && !acc.sorted {
                    acc.points.sort_by(|a, b| a.0.total_cmp(&b.0));
                }
            }
            non_empty
                .into_iter()
                .map(|acc| SeriesData {
                    name: acc.name,
                    points: acc.points,
                })
                .collect()
        }
        StandardKind::Scatter => non_empty
            .into_iter()
            .map(|acc| SeriesData {
                name: acc.name,
                points: acc.points,
            })
            .collect(),
    };

    let y_label = if spec.y_cols.len() == 1 {
        schema[spec.y_cols[0]].name.clone()
    } else {
        String::new()
    };
    let show_legend = series.len() > 1 || spec.series_col.is_some();

    Ok(Some(ChartModel {
        heading: spec.heading,
        show_legend,
        content: ChartContent::Standard(StandardChart {
            kind,
            x_kind: spec.x_kind,
            x_label: spec.x_label,
            y_label,
            categories: state.categories,
            series,
        }),
    }))
}

fn sum_duplicate_bars(points: Vec<(f64, f64)>) -> Vec<(f64, f64)> {
    let mut index_by_x: HashMap<u64, usize> = HashMap::with_capacity(points.len());
    let mut out: Vec<(f64, f64)> = Vec::with_capacity(points.len());
    for (raw_x, y) in points {
        let x = if raw_x == 0.0 { 0.0 } else { raw_x };
        let key = x.to_bits();
        if let Some(&idx) = index_by_x.get(&key) {
            let sum = out[idx].1 + y;
            out[idx].1 = if sum.is_finite() {
                sum
            } else {
                sum.signum() * MAX_MAGNITUDE
            };
        } else {
            let idx = out.len();
            index_by_x.insert(key, idx);
            out.push((x, y));
        }
    }
    out
}

fn ingest_heatmap_batch(
    schema: &[InputColumn],
    spec: &HeatmapSpec,
    state: &mut HeatmapState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
) -> Result<()> {
    for row in rows {
        // 1. Validate X coordinate (numeric or time).
        let x_val = match spec.x_kind {
            XAxisKind::Numeric => {
                match value_to_f64(&schema[spec.x_col].data_type, &row[spec.x_col]) {
                    Some(v) => v,
                    None => continue,
                }
            }
            XAxisKind::Time { .. } => {
                match time_to_secs(&schema[spec.x_col].data_type, &row[spec.x_col]) {
                    Some(v) => v,
                    None => continue,
                }
            }
            XAxisKind::Category => unreachable!("heatmap X is always numeric or time"),
        };

        // 2. Validate numeric/time Y before touching categories or series.
        let numeric_y = match (spec.y_col, spec.y_kind) {
            (Some(y_idx), Some(HeatmapYKind::Numeric { is_time: false, .. })) => {
                match value_to_f64(&schema[y_idx].data_type, &row[y_idx]) {
                    Some(v) => Some(v),
                    None => continue,
                }
            }
            (Some(y_idx), Some(HeatmapYKind::Numeric { is_time: true, .. })) => {
                match time_to_secs(&schema[y_idx].data_type, &row[y_idx]) {
                    Some(v) => Some(v),
                    None => continue,
                }
            }
            _ => None,
        };

        // 3. Extract weights (or unit weight 1.0 for row counting); reject negatives.
        state.valid_w_scratch.clear();
        if spec.value_cols.is_empty() {
            state.valid_w_scratch.push((0, 1.0));
        } else {
            for (v_pos, &v_idx) in spec.value_cols.iter().enumerate() {
                if let Some(w) = value_to_f64(&schema[v_idx].data_type, &row[v_idx]) {
                    if w < 0.0 {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "Heatmap values cannot be negative (column '{}' has value {w})",
                                schema[v_idx].name
                            ),
                        ));
                    }
                    state.valid_w_scratch.push((v_pos, w));
                }
            }
            if state.valid_w_scratch.is_empty() {
                continue;
            }
        }

        // 4. Resolve Y value (interning category only now that the row is plottable).
        let y_val = match (spec.y_col, spec.y_kind) {
            (None, _) => HeatmapYVal::None,
            (Some(_), Some(HeatmapYKind::Numeric { .. })) => {
                let y = numeric_y.expect("validated numeric Y");
                if y < state.y_min {
                    state.y_min = y;
                }
                if y > state.y_max {
                    state.y_max = y;
                }
                HeatmapYVal::Numeric(y)
            }
            (Some(y_idx), Some(HeatmapYKind::Category)) => {
                let cat = value_to_category(&schema[y_idx].data_type, &row[y_idx], text_scratch);
                let cat_idx = if let Some(&existing) = state.y_category_map.get(&cat) {
                    existing
                } else {
                    let next = state.y_categories.len();
                    if next >= MAX_HEATMAP_CATEGORY_ROWS {
                        return Err(Error::new(
                            ErrorCode::SqlLimitExceeded,
                            format!(
                                "Heatmap exceeds maximum of {MAX_HEATMAP_CATEGORY_ROWS} category rows"
                            ),
                        ));
                    }
                    state.y_categories.push(cat.clone());
                    state.y_category_map.insert(cat, next);
                    next
                };
                HeatmapYVal::Category(cat_idx)
            }
            (Some(_), None) => unreachable!("y_col implies y_kind"),
        };

        // 5. Resolve series index and append samples.
        let series_label = spec
            .series_col
            .map(|s_idx| value_to_category(&schema[s_idx].data_type, &row[s_idx], text_scratch));

        for &(v_pos, weight) in &state.valid_w_scratch {
            let series_idx = match &series_label {
                None => v_pos,
                Some(label) => {
                    let full_name = if spec.value_cols.len() <= 1 {
                        label.clone()
                    } else {
                        format!("{label} ({})", schema[spec.value_cols[v_pos]].name)
                    };
                    if let Some(&existing) = state.series_map.get(&full_name) {
                        existing
                    } else {
                        let next = state.series_names.len();
                        if next >= MAX_SERIES {
                            return Err(Error::new(
                                ErrorCode::SqlLimitExceeded,
                                format!("Heatmap exceeds maximum of {MAX_SERIES} series"),
                            ));
                        }
                        state.series_names.push(full_name.clone());
                        state.series_map.insert(full_name, next);
                        next
                    }
                }
            };

            state.samples.push(HeatmapSample {
                x: x_val,
                y: y_val,
                series_idx,
                weight,
            });
        }
    }

    Ok(())
}

fn finish_heatmap(
    schema: &[InputColumn],
    spec: HeatmapSpec,
    state: HeatmapState,
) -> Result<Option<ChartModel>> {
    if state.samples.is_empty() {
        return Ok(None);
    }

    let y_axis = match (spec.y_col, spec.y_kind) {
        (None, _) => HeatmapYAxis::SingleStripe,
        (Some(y_idx), Some(HeatmapYKind::Numeric { is_time, date_only })) => {
            HeatmapYAxis::Numeric {
                label: schema[y_idx].name.clone(),
                min: state.y_min,
                max: state.y_max,
                is_time,
                date_only,
            }
        }
        (Some(y_idx), Some(HeatmapYKind::Category)) => HeatmapYAxis::Category {
            label: schema[y_idx].name.clone(),
            categories: state.y_categories,
        },
        (Some(_), None) => unreachable!("y_col implies y_kind"),
    };

    let value_label = match spec.value_cols.as_slice() {
        [] => "count".to_owned(),
        [only] => schema[*only].name.clone(),
        _ => String::new(),
    };
    let show_legend = state.series_names.len() > 1 || spec.series_col.is_some();

    Ok(Some(ChartModel {
        heading: spec.heading,
        show_legend,
        content: ChartContent::Heatmap(HeatmapChart {
            x_kind: spec.x_kind,
            x_label: spec.x_label,
            y_axis,
            value_label,
            series_names: state.series_names,
            samples: state.samples,
        }),
    }))
}

/* -------------------------------------------------------------------------- */
/* Type classification & value conversion helpers                             */
/* -------------------------------------------------------------------------- */

fn unwrap_type(mut ty: &DataType) -> &DataType {
    loop {
        match ty {
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => ty = inner,
            DataType::SimpleAggregateFunction(sig) => ty = &sig.args[0],
            _ => return ty,
        }
    }
}

fn is_numeric_type(ty: &DataType) -> bool {
    let base = unwrap_type(ty);
    base.is_number() || base.is_decimal()
}

fn is_time_type(ty: &DataType) -> bool {
    unwrap_type(ty).is_date_or_date_time()
}

fn is_numeric_or_time_type(ty: &DataType) -> bool {
    is_numeric_type(ty) || is_time_type(ty)
}

fn classify_axis_kind(ty: &DataType) -> XAxisKind {
    match unwrap_type(ty) {
        DataType::Date | DataType::Date32 => XAxisKind::Time { date_only: true },
        DataType::DateTime(_) | DataType::DateTime64(..) => XAxisKind::Time { date_only: false },
        base if base.is_number() || base.is_decimal() => XAxisKind::Numeric,
        _ => XAxisKind::Category,
    }
}

fn value_to_f64(ty: &DataType, val: &Value) -> Option<f64> {
    if val.is_null() {
        return None;
    }
    let num = match (unwrap_type(ty), val) {
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            Value::UInt64(v),
        ) => Some(*v as f64),
        (DataType::UInt128, Value::UInt128(_)) => val.as_u128().map(|v| v as f64),
        (DataType::UInt256, Value::UInt256(v)) => Some(v.to_f64()),
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, Value::Int64(v)) => {
            Some(*v as f64)
        }
        (DataType::Int128, Value::Int128(_)) => val.as_i128().map(|v| v as f64),
        (DataType::Int256, Value::Int256(v)) => Some(v.to_f64()),
        (
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64,
            Value::Float64(v),
        ) => Some(*v),
        (DataType::Decimal { scale, .. }, _) => val
            .as_i256()
            .map(|unscaled| decimal_to_f64(unscaled, *scale)),
        _ => None,
    }?;
    (num.is_finite() && num.abs() <= MAX_MAGNITUDE).then_some(num)
}

fn time_to_secs(ty: &DataType, val: &Value) -> Option<f64> {
    if val.is_null() {
        return None;
    }
    let secs = match (unwrap_type(ty), val) {
        (DataType::Date, Value::UInt64(days)) => Some((*days as f64) * (SECONDS_PER_DAY as f64)),
        (DataType::Date32, Value::Int64(days)) => Some((*days as f64) * (SECONDS_PER_DAY as f64)),
        (DataType::DateTime(_), Value::UInt64(s)) => Some(*s as f64),
        (DataType::DateTime64(precision, _), Value::Int64(ticks)) => {
            let scale = ticks_per_second(*precision) as f64;
            Some((*ticks as f64) / scale)
        }
        _ => None,
    }?;
    (secs.is_finite() && secs.abs() <= MAX_MAGNITUDE).then_some(secs)
}

fn value_to_category(ty: &DataType, val: &Value, scratch: &mut Vec<u8>) -> String {
    if val.is_null() {
        return "NULL".to_owned();
    }
    scratch.clear();
    write_text(ty, val, TextStyle::Plain, scratch);
    String::from_utf8_lossy(scratch).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_fileformat::options::ChartCharset;

    fn col(name: &str, ty: &str) -> InputColumn {
        InputColumn::new(name, DataType::from_name(ty).unwrap())
    }

    #[test]
    fn resolves_render_and_color_from_terminal_context() {
        let opts = FormatOptions::default();
        let tty = TerminalContext {
            is_terminal: true,
            cols: Some(120),
            rows: Some(40),
        };
        let pipe = TerminalContext::default();
        assert_eq!(resolve_render(&opts, tty), ResolvedRender::Text);
        assert_eq!(resolve_render(&opts, pipe), ResolvedRender::Svg);
        assert!(resolve_color(&opts, tty));
        assert!(!resolve_color(&opts, pipe));

        let forced = FormatOptions {
            chart_render: ChartRender::Svg,
            chart_color: ChartColor::On,
            chart_charset: ChartCharset::Ascii,
            ..Default::default()
        };
        assert_eq!(resolve_render(&forced, tty), ResolvedRender::Svg);
        assert!(resolve_color(&forced, pipe));
    }

    #[test]
    fn single_column_uses_synthetic_row_number_and_resolves_to_line() {
        let schema = vec![col("v", "Float64")];
        let mut collector = ChartCollector::new(&schema, &FormatOptions::default()).unwrap();
        let rows = vec![
            vec![Value::Float64(10.0)],
            vec![Value::Float64(f64::NAN)],
            vec![Value::Float64(30.0)],
        ];
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Line);
        assert!(!model.show_legend);
        let ChartContent::Standard(std) = model.content else {
            panic!("expected standard chart");
        };
        assert_eq!(std.y_label, "v");
        assert_eq!(std.series[0].points, vec![(1.0, 10.0), (3.0, 30.0)]);
    }

    #[test]
    fn auto_detects_scatter_for_unsorted_numeric_x() {
        let schema = vec![col("x", "Int64"), col("y", "Float64")];
        let mut collector = ChartCollector::new(&schema, &FormatOptions::default()).unwrap();
        let rows = vec![
            vec![Value::Int64(3), Value::Float64(1.0)],
            vec![Value::Int64(1), Value::Float64(2.0)],
            vec![Value::Int64(2), Value::Float64(3.0)],
        ];
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Scatter);
    }

    #[test]
    fn category_bar_sums_duplicates_and_skips_null_y_without_starting_category() {
        let schema = vec![col("cat", "Nullable(String)"), col("v", "Nullable(Int64)")];
        let mut collector = ChartCollector::new(&schema, &FormatOptions::default()).unwrap();
        let rows = vec![
            vec![Value::string("skip_me"), Value::Null],
            vec![Value::string("a"), Value::Int64(10)],
            vec![Value::Null, Value::Int64(5)],
            vec![Value::string("a"), Value::Int64(7)],
        ];
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Bar);
        let ChartContent::Standard(std) = model.content else {
            panic!("expected standard chart");
        };
        assert_eq!(std.categories, vec!["a", "NULL"]);
        assert_eq!(std.series[0].points, vec![(0.0, 17.0), (1.0, 5.0)]);
    }

    #[test]
    fn ambiguous_non_numeric_columns_return_invalid_argument() {
        let schema = vec![
            col("x", "Int64"),
            col("s1", "String"),
            col("s2", "String"),
            col("y", "Int64"),
        ];
        let err = ChartCollector::new(&schema, &FormatOptions::default()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
        assert!(err.message().contains("chart_series_column"));
    }

    #[test]
    fn heatmap_two_columns_with_value_column_uses_single_stripe_and_rejects_negatives() {
        let schema = vec![col("x", "Int64"), col("w", "Float64")];
        let opts = FormatOptions {
            chart_kind: ChartKind::Heatmap,
            chart_value_columns: "w".to_owned(),
            ..Default::default()
        };
        let mut collector = ChartCollector::new(&schema, &opts).unwrap();
        let rows = vec![
            vec![Value::Int64(1), Value::Float64(2.5)],
            vec![Value::Int64(2), Value::Float64(4.0)],
        ];
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        let ChartContent::Heatmap(hm) = model.content else {
            panic!("expected heatmap");
        };
        assert_eq!(hm.y_axis, HeatmapYAxis::SingleStripe);
        assert_eq!(hm.value_label, "w");
        let binned = hm.bin(10, 10);
        assert_eq!(binned.y_count, 1);
        assert_eq!(binned.max_cell_total, 4.0);

        let mut bad = ChartCollector::new(&schema, &opts).unwrap();
        let err = bad
            .push_batch(
                OutputBatch::new(&schema, &[vec![Value::Int64(1), Value::Float64(-1.0)]]).unwrap(),
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    #[test]
    fn max_chart_rows_enforces_sql_limit_exceeded() {
        let schema = vec![col("y", "Int64")];
        let opts = FormatOptions {
            max_chart_rows: 2,
            ..Default::default()
        };
        let mut collector = ChartCollector::new(&schema, &opts).unwrap();
        let rows = vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
        ];
        let err = collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded);
    }
}
