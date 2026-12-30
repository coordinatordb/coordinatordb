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

use super::ticks::{HeatmapAxisBins, HistogramEdges};

/** Maximum distinct series allowed in a standard chart, heatmap, histogram, bubble, pie/donut, or sparkline. */
pub const MAX_SERIES: usize = 100;
/** Maximum total bars or candles allowed in a bar, stacked bar, or candlestick chart. */
pub const MAX_BARS: usize = 10_000;
/** Maximum distinct categorical Y rows allowed in a heatmap. */
pub const MAX_HEATMAP_CATEGORY_ROWS: usize = 1_000;
/** Maximum distinct boxes allowed in a boxplot chart. */
pub const MAX_BOXES: usize = MAX_HEATMAP_CATEGORY_ROWS;
/** Maximum explicit bin count allowed in a histogram chart. */
pub const MAX_HISTOGRAM_BINS: usize = 1_000;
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
    Area,
    StackedBar,
    StackedArea,
    Step,
    Histogram,
    Boxplot,
    Candlestick,
    Bubble,
    Pie,
    Donut,
    Sparkline,
}

/** Concrete output renderer after resolving [`ChartRender::Auto`]. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedRender {
    Text,
    Svg,
}

/** Standard XY chart geometry sharing the `(x, y..., optional series)` data model. */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StandardKind {
    Line,
    Bar,
    Scatter,
    Area,
    StackedBar,
    StackedArea,
    Step,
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

/** Finalized data for a line, area, step, stacked area, bar, stacked bar, or scatter chart. */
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

    /**
     * Minimum and maximum stacked Y totals across all distinct X coordinates, or `None`
     * if empty.
     *
     * Sums non-negative Y values across series that share the same X coordinate so
     * renderers for [`StandardKind::StackedBar`] and [`StandardKind::StackedArea`] can
     * size their Y axis directly.
     */
    pub fn stacked_y_bounds(&self) -> Option<(f64, f64)> {
        let mut totals_by_x: HashMap<u64, f64> = HashMap::new();
        for s in &self.series {
            for &(raw_x, y) in &s.points {
                let x = if raw_x == 0.0 { 0.0 } else { raw_x };
                totals_by_x
                    .entry(x.to_bits())
                    .and_modify(|sum| *sum = checked_add_bounded(*sum, y))
                    .or_insert(y);
            }
        }
        if totals_by_x.is_empty() {
            return None;
        }
        let max = totals_by_x.values().copied().fold(0.0_f64, f64::max);
        Some((0.0, max))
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
            .map_or(0.0, |slice| {
                slice
                    .iter()
                    .fold(0.0_f64, |acc, &weight| checked_add_bounded(acc, weight))
            })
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
            cells[offset] = checked_add_bounded(cells[offset], sample.weight);
        }

        let mut max_cell_total = 0.0_f64;
        for tile in cells.chunks_exact(series_count) {
            let total = tile
                .iter()
                .fold(0.0_f64, |acc, &weight| checked_add_bounded(acc, weight));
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

/** One pre-binned interval of a [`HistogramChart`]. */
#[derive(Clone, Debug, PartialEq)]
pub struct HistogramBin {
    /** Inclusive lower edge of this bin. */
    pub start: f64,
    /** Upper edge of this bin (exclusive for all bins except the last). */
    pub end: f64,
    /** Sample counts per series, aligned with [`HistogramChart::series_names`]. */
    pub counts: Vec<u64>,
}

/** Finalized data for a pre-binned distribution histogram chart. */
#[derive(Clone, Debug, PartialEq)]
pub struct HistogramChart {
    /** Name of the numeric value column being binned. */
    pub x_label: String,
    /** One entry for single-series histograms, multiple when `chart_series_column` is set. */
    pub series_names: Vec<String>,
    /** Ordered equal-width bins covering all ingested samples. */
    pub bins: Vec<HistogramBin>,
}

impl HistogramChart {
    /** Lower edge of the first bin and upper edge of the last bin, or `None` if empty. */
    pub fn x_bounds(&self) -> Option<(f64, f64)> {
        let first = self.bins.first()?;
        let last = self.bins.last()?;
        Some((first.start, last.end))
    }

    /** Largest summed count across all series in any single bin. */
    pub fn max_bin_total(&self) -> u64 {
        self.bins
            .iter()
            .map(|bin| bin.counts.iter().copied().fold(0u64, u64::saturating_add))
            .max()
            .unwrap_or(0)
    }
}

/** Five-number summary (`min`, `Q1`, `median`, `Q3`, `max`) and sample count for one box. */
#[derive(Clone, Debug, PartialEq)]
pub struct BoxSummary {
    /** Group or column label for this box. */
    pub name: String,
    pub min: f64,
    pub q1: f64,
    pub median: f64,
    pub q3: f64,
    pub max: f64,
    /** Number of valid finite observations included in this summary. */
    pub count: usize,
}

/** Finalized data for a box-and-whisker distribution chart. */
#[derive(Clone, Debug, PartialEq)]
pub struct BoxplotChart {
    /** Category column name when grouped by a column, or empty when each numeric column is a box. */
    pub group_label: String,
    /** Numeric value column name when summarizing one column, or empty across multiple columns. */
    pub value_label: String,
    /** Ordered five-number summaries, one per group or column. */
    pub boxes: Vec<BoxSummary>,
}

impl BoxplotChart {
    /** Overall `(min, max)` across all boxes, or `None` if empty. */
    pub fn value_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for b in &self.boxes {
            if b.min < min {
                min = b.min;
            }
            if b.max > max {
                max = b.max;
            }
        }
        (min <= max).then_some((min, max))
    }
}

/** One normalized OHLC candle with `high >= max(open, close)` and `low <= min(open, close)`. */
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Candle {
    /** X coordinate: Unix seconds for time axes, numeric value, or category index as `f64`. */
    pub x: f64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/** Finalized data for an OHLC financial candlestick chart. */
#[derive(Clone, Debug, PartialEq)]
pub struct CandlestickChart {
    pub x_kind: XAxisKind,
    pub x_label: String,
    pub y_label: String,
    /** Category labels in first-seen result order when `x_kind == XAxisKind::Category`. */
    pub categories: Vec<String>,
    /** Candles ordered by `x` for numeric/time axes, or in result order for categorical X. */
    pub candles: Vec<Candle>,
}

impl CandlestickChart {
    /** Minimum and maximum X coordinate across all candles, or `None` if empty. */
    pub fn x_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for c in &self.candles {
            if c.x < min {
                min = c.x;
            }
            if c.x > max {
                max = c.x;
            }
        }
        (min <= max).then_some((min, max))
    }

    /** Minimum wick low and maximum wick high across all candles, or `None` if empty. */
    pub fn y_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for c in &self.candles {
            if c.low < min {
                min = c.low;
            }
            if c.high > max {
                max = c.high;
            }
        }
        (min <= max).then_some((min, max))
    }
}

/** One bubble observation with `(x, y)` coordinates and non-negative `size`. */
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BubblePoint {
    pub x: f64,
    pub y: f64,
    pub size: f64,
}

/** One named series of [`BubblePoint`] entries. */
#[derive(Clone, Debug, PartialEq)]
pub struct BubbleSeries {
    pub name: String,
    pub points: Vec<BubblePoint>,
}

/** Finalized data for a 3-variable bubble chart (`x`, `y`, non-negative `size`). */
#[derive(Clone, Debug, PartialEq)]
pub struct BubbleChart {
    /** Always [`XAxisKind::Numeric`] or [`XAxisKind::Time`]. */
    pub x_kind: XAxisKind,
    pub x_label: String,
    pub y_label: String,
    pub size_label: String,
    pub series: Vec<BubbleSeries>,
}

impl BubbleChart {
    /** Minimum and maximum X coordinate across all bubble series, or `None` if empty. */
    pub fn x_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for s in &self.series {
            for p in &s.points {
                if p.x < min {
                    min = p.x;
                }
                if p.x > max {
                    max = p.x;
                }
            }
        }
        (min <= max).then_some((min, max))
    }

    /** Minimum and maximum Y coordinate across all bubble series, or `None` if empty. */
    pub fn y_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for s in &self.series {
            for p in &s.points {
                if p.y < min {
                    min = p.y;
                }
                if p.y > max {
                    max = p.y;
                }
            }
        }
        (min <= max).then_some((min, max))
    }

    /** Minimum and maximum non-negative bubble size across all series, or `None` if empty. */
    pub fn size_bounds(&self) -> Option<(f64, f64)> {
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for s in &self.series {
            for p in &s.points {
                if p.size < min {
                    min = p.size;
                }
                if p.size > max {
                    max = p.size;
                }
            }
        }
        (min <= max).then_some((min, max))
    }
}

/** One proportional slice in a [`PieChart`] (pie or donut). */
#[derive(Clone, Debug, PartialEq)]
pub struct PieSlice {
    /** Display label for this slice. */
    pub name: String,
    /** Non-negative summed slice value. */
    pub value: f64,
}

/** Finalized data for a proportional pie or donut chart. */
#[derive(Clone, Debug, PartialEq)]
pub struct PieChart {
    /** `true` for [`ChartKind::Donut`], `false` for [`ChartKind::Pie`]. */
    pub donut: bool,
    /** Label column name, or empty when rows use synthetic `#1`, `#2`, ... labels. */
    pub label_name: String,
    /** Numeric value column name. */
    pub value_name: String,
    /** Strictly positive sum of all [`PieSlice::value`] entries. */
    pub total: f64,
    /** Ordered slices with duplicate labels already summed. */
    pub slices: Vec<PieSlice>,
}

/** One compact trend strip inside a [`SparklineChart`]. */
#[derive(Clone, Debug, PartialEq)]
pub struct SparklineSeries {
    pub name: String,
    /** Ordered non-empty sequence of finite Y values. */
    pub values: Vec<f64>,
    pub min: f64,
    pub max: f64,
    pub last: f64,
}

/** Finalized data for compact multi-series trend sparklines. */
#[derive(Clone, Debug, PartialEq)]
pub struct SparklineChart {
    pub series: Vec<SparklineSeries>,
}

/** Variant payload of a finalized [`ChartModel`]. */
#[derive(Clone, Debug, PartialEq)]
pub enum ChartContent {
    Standard(StandardChart),
    Heatmap(HeatmapChart),
    Histogram(HistogramChart),
    Boxplot(BoxplotChart),
    Candlestick(CandlestickChart),
    Bubble(BubbleChart),
    Pie(PieChart),
    Sparkline(SparklineChart),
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
                StandardKind::Area => ResolvedKind::Area,
                StandardKind::StackedBar => ResolvedKind::StackedBar,
                StandardKind::StackedArea => ResolvedKind::StackedArea,
                StandardKind::Step => ResolvedKind::Step,
            },
            ChartContent::Heatmap(_) => ResolvedKind::Heatmap,
            ChartContent::Histogram(_) => ResolvedKind::Histogram,
            ChartContent::Boxplot(_) => ResolvedKind::Boxplot,
            ChartContent::Candlestick(_) => ResolvedKind::Candlestick,
            ChartContent::Bubble(_) => ResolvedKind::Bubble,
            ChartContent::Pie(pie) => {
                if pie.donut {
                    ResolvedKind::Donut
                } else {
                    ResolvedKind::Pie
                }
            }
            ChartContent::Sparkline(_) => ResolvedKind::Sparkline,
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

/** Validated column-role plan for a histogram chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistogramSpec {
    pub value_col: usize,
    pub series_col: Option<usize>,
    /** Target bin count from `chart_bins` (`0` means auto-compute). */
    pub requested_bins: usize,
    pub heading: String,
}

/** Validated column-role plan for a boxplot chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoxplotSpec {
    pub group_col: Option<usize>,
    pub value_cols: Vec<usize>,
    pub heading: String,
}

/** Validated column-role plan for a candlestick chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CandlestickSpec {
    /** `None` when a 4-column numeric query uses implicit 1-based row numbers for X. */
    pub x_col: Option<usize>,
    pub x_kind: XAxisKind,
    pub x_label: String,
    /** Column indices in `[open, high, low, close]` order. */
    pub ohlc_cols: [usize; 4],
    pub heading: String,
}

/** Validated column-role plan for a bubble chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BubbleSpec {
    pub x_col: usize,
    pub x_kind: XAxisKind,
    pub y_col: usize,
    pub size_col: usize,
    pub series_col: Option<usize>,
    pub heading: String,
}

/** Validated column-role plan for a pie or donut chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PieSpec {
    pub donut: bool,
    /** `None` when a single numeric column labels rows as `"#1"`, `"#2"`, ... */
    pub label_col: Option<usize>,
    pub value_col: usize,
    pub heading: String,
}

/** Validated column-role plan for a sparkline chart. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SparklineSpec {
    pub x_col: Option<usize>,
    pub x_kind: XAxisKind,
    pub y_cols: Vec<usize>,
    pub series_col: Option<usize>,
    pub heading: String,
}

/** Validated column-role assignment inferred from a result schema and [`FormatOptions`]. */
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChartSpec {
    Standard(StandardSpec),
    Heatmap(HeatmapSpec),
    Histogram(HistogramSpec),
    Boxplot(BoxplotSpec),
    Candlestick(CandlestickSpec),
    Bubble(BubbleSpec),
    Pie(PieSpec),
    Sparkline(SparklineSpec),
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
     * * `SQL_LIMIT_EXCEEDED` - more than [`MAX_SERIES`] explicit Y/value columns (or
     *   more than [`MAX_BOXES`] boxplot columns) were selected.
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
            ChartKind::Histogram => infer_histogram_spec(schema, options).map(Self::Histogram),
            ChartKind::Boxplot => infer_boxplot_spec(schema, options).map(Self::Boxplot),
            ChartKind::Candlestick => {
                infer_candlestick_spec(schema, options).map(Self::Candlestick)
            }
            ChartKind::Bubble => infer_bubble_spec(schema, options).map(Self::Bubble),
            ChartKind::Pie => infer_pie_spec(schema, options, false).map(Self::Pie),
            ChartKind::Donut => infer_pie_spec(schema, options, true).map(Self::Pie),
            ChartKind::Sparkline => infer_sparkline_spec(schema, options).map(Self::Sparkline),
            ChartKind::Auto
            | ChartKind::Line
            | ChartKind::Bar
            | ChartKind::Scatter
            | ChartKind::Area
            | ChartKind::StackedBar
            | ChartKind::StackedArea
            | ChartKind::Step => infer_standard_spec(schema, options).map(Self::Standard),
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
    Histogram(HistogramState),
    Boxplot(BoxplotState),
    Candlestick(CandlestickState),
    Bubble(BubbleState),
    Pie(PieState),
    Sparkline(SparklineState),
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

#[derive(Debug)]
struct HistogramState {
    series_names: Vec<String>,
    series_map: HashMap<String, usize>,
    samples: Vec<(f64, usize)>,
}

#[derive(Debug)]
struct BoxGroupAccum {
    name: String,
    values: Vec<f64>,
}

#[derive(Debug)]
struct BoxplotState {
    groups: Vec<BoxGroupAccum>,
    group_map: HashMap<String, usize>,
    valid_y_scratch: Vec<(usize, f64)>,
}

#[derive(Debug)]
struct CandlestickState {
    categories: Vec<String>,
    category_map: HashMap<String, usize>,
    candles: Vec<Candle>,
    last_x: Option<f64>,
    sorted: bool,
}

#[derive(Debug)]
struct BubbleState {
    series: Vec<BubbleSeries>,
    series_map: HashMap<String, usize>,
}

#[derive(Debug)]
struct PieState {
    slices: Vec<PieSlice>,
    slice_map: HashMap<String, usize>,
}

#[derive(Debug)]
struct SparklineState {
    series: Vec<StandardSeriesAccum>,
    series_map: HashMap<String, usize>,
    valid_y_scratch: Vec<(usize, f64)>,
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
            ChartSpec::Histogram(hist_spec) => {
                let mut series_names = Vec::new();
                if hist_spec.series_col.is_none() {
                    series_names.push(schema[hist_spec.value_col].name.clone());
                }
                CollectorState::Histogram(HistogramState {
                    series_names,
                    series_map: HashMap::new(),
                    samples: Vec::new(),
                })
            }
            ChartSpec::Boxplot(box_spec) => {
                let mut groups = Vec::new();
                if box_spec.group_col.is_none() {
                    for &col_idx in &box_spec.value_cols {
                        groups.push(BoxGroupAccum {
                            name: schema[col_idx].name.clone(),
                            values: Vec::new(),
                        });
                    }
                }
                CollectorState::Boxplot(BoxplotState {
                    groups,
                    group_map: HashMap::new(),
                    valid_y_scratch: Vec::with_capacity(box_spec.value_cols.len()),
                })
            }
            ChartSpec::Candlestick(_) => CollectorState::Candlestick(CandlestickState {
                categories: Vec::new(),
                category_map: HashMap::new(),
                candles: Vec::new(),
                last_x: None,
                sorted: true,
            }),
            ChartSpec::Bubble(bubble_spec) => {
                let mut series = Vec::new();
                if bubble_spec.series_col.is_none() {
                    series.push(BubbleSeries {
                        name: schema[bubble_spec.y_col].name.clone(),
                        points: Vec::new(),
                    });
                }
                CollectorState::Bubble(BubbleState {
                    series,
                    series_map: HashMap::new(),
                })
            }
            ChartSpec::Pie(_) => CollectorState::Pie(PieState {
                slices: Vec::new(),
                slice_map: HashMap::new(),
            }),
            ChartSpec::Sparkline(spark_spec) => {
                let mut series = Vec::new();
                if spark_spec.series_col.is_none() {
                    for &col_idx in &spark_spec.y_cols {
                        series.push(StandardSeriesAccum {
                            name: schema[col_idx].name.clone(),
                            points: Vec::new(),
                            last_x: None,
                            sorted: true,
                        });
                    }
                }
                CollectorState::Sparkline(SparklineState {
                    series,
                    series_map: HashMap::new(),
                    valid_y_scratch: Vec::with_capacity(spark_spec.y_cols.len()),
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
     * * `SQL_LIMIT_EXCEEDED` - `max_chart_rows`, [`MAX_SERIES`], [`MAX_BARS`],
     *   [`MAX_HEATMAP_CATEGORY_ROWS`], or [`MAX_BOXES`] is exceeded.
     * * `INVALID_ARGUMENT` - a negative value appears where non-negative values are
     *   required (stacked bar, stacked area, heatmap, bubble size, pie, or donut).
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
            (ChartSpec::Histogram(spec), CollectorState::Histogram(state)) => {
                ingest_histogram_batch(
                    &self.schema,
                    spec,
                    state,
                    &mut self.text_scratch,
                    batch.rows,
                )
            }
            (ChartSpec::Boxplot(spec), CollectorState::Boxplot(state)) => ingest_boxplot_batch(
                &self.schema,
                spec,
                state,
                &mut self.text_scratch,
                batch.rows,
            ),
            (ChartSpec::Candlestick(spec), CollectorState::Candlestick(state)) => {
                ingest_candlestick_batch(
                    &self.schema,
                    spec,
                    state,
                    &mut self.text_scratch,
                    batch.rows,
                    start_row,
                )
            }
            (ChartSpec::Bubble(spec), CollectorState::Bubble(state)) => ingest_bubble_batch(
                &self.schema,
                spec,
                state,
                &mut self.text_scratch,
                batch.rows,
            ),
            (ChartSpec::Pie(spec), CollectorState::Pie(state)) => ingest_pie_batch(
                &self.schema,
                spec,
                state,
                &mut self.text_scratch,
                batch.rows,
                start_row,
            ),
            (ChartSpec::Sparkline(spec), CollectorState::Sparkline(state)) => {
                ingest_sparkline_batch(
                    &self.schema,
                    spec,
                    state,
                    &mut self.text_scratch,
                    batch.rows,
                    start_row,
                )
            }
            _ => unreachable!("collector spec and state always match"),
        }
    }

    /**
     * Finalize ingested rows into a [`ChartModel`].
     *
     * Resolves [`ChartKind::Auto`], sums duplicate X entries for bar and stacked charts
     * while preserving order, sorts points by X for continuous curve/candle charts, bins
     * histogram observations, and computes five-number summaries for boxplots.
     *
     * # Returns
     *
     * `Ok(None)` when zero plottable rows were ingested (or a pie/donut chart totals `0`).
     *
     * # Errors
     *
     * * `SQL_LIMIT_EXCEEDED` - a bar or stacked bar chart exceeds [`MAX_BARS`].
     */
    pub fn finish(self) -> Result<Option<ChartModel>> {
        match (self.spec, self.state) {
            (ChartSpec::Standard(spec), CollectorState::Standard(state)) => {
                finish_standard(&self.schema, spec, state)
            }
            (ChartSpec::Heatmap(spec), CollectorState::Heatmap(state)) => {
                finish_heatmap(&self.schema, spec, state)
            }
            (ChartSpec::Histogram(spec), CollectorState::Histogram(state)) => {
                Ok(finish_histogram(&self.schema, spec, state))
            }
            (ChartSpec::Boxplot(spec), CollectorState::Boxplot(state)) => {
                Ok(finish_boxplot(&self.schema, spec, state))
            }
            (ChartSpec::Candlestick(spec), CollectorState::Candlestick(state)) => {
                Ok(finish_candlestick(spec, state))
            }
            (ChartSpec::Bubble(spec), CollectorState::Bubble(state)) => {
                Ok(finish_bubble(&self.schema, spec, state))
            }
            (ChartSpec::Pie(spec), CollectorState::Pie(state)) => {
                Ok(finish_pie(&self.schema, spec, state))
            }
            (ChartSpec::Sparkline(spec), CollectorState::Sparkline(state)) => {
                Ok(finish_sparkline(spec, state))
            }
            _ => unreachable!("collector spec and state always match"),
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Column-role inference                                                      */
/* -------------------------------------------------------------------------- */

fn reject_value_columns_option(options: &FormatOptions) -> Result<()> {
    if !options.chart_value_columns.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Setting 'chart_value_columns' is only valid for heatmap, bubble, pie, and donut charts",
        ));
    }
    Ok(())
}

fn infer_standard_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<StandardSpec> {
    reject_value_columns_option(options)?;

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

fn infer_histogram_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<HistogramSpec> {
    reject_value_columns_option(options)?;

    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_y =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;
    let explicit_series =
        parse_optional_column(schema, &options.chart_series_column, "chart_series_column")?;

    if explicit_y.len() > 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Histogram supports at most one numeric column in 'chart_y_columns'",
        ));
    }
    if explicit_x.is_some() && !explicit_y.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Histogram uses a single numeric column; specify either 'chart_x_column' or 'chart_y_columns', not both",
        ));
    }

    let explicit_val = explicit_x.or_else(|| explicit_y.first().copied());
    if let (Some(v), Some(s)) = (explicit_val, explicit_series)
        && v == s
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Column '{}' cannot be both the histogram value column and chart_series_column",
                schema[v].name
            ),
        ));
    }

    let value_col = if let Some(v) = explicit_val {
        if !is_numeric_type(&schema[v].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Histogram value column '{}' must be numeric, got {}",
                    schema[v].name, schema[v].data_type
                ),
            ));
        }
        v
    } else {
        (0..schema.len())
            .find(|&idx| explicit_series != Some(idx) && is_numeric_type(&schema[idx].data_type))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "Histogram requires a numeric column; specify chart_x_column or chart_y_columns",
                )
            })?
    };

    let series_col = if let Some(s) = explicit_series {
        Some(s)
    } else {
        let non_numeric: Vec<usize> = (0..schema.len())
            .filter(|&idx| idx != value_col && !is_numeric_type(&schema[idx].data_type))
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
                        "Ambiguous histogram column roles: multiple non-numeric columns ({names}); \
                         specify chart_series_column"
                    ),
                ));
            }
        }
    };

    let requested_bins = if options.chart_bins == 0 {
        0
    } else {
        usize::try_from(options.chart_bins)
            .unwrap_or(MAX_HISTOGRAM_BINS)
            .clamp(1, MAX_HISTOGRAM_BINS)
    };

    Ok(HistogramSpec {
        value_col,
        series_col,
        requested_bins,
        heading: options.chart_heading.clone(),
    })
}

fn infer_boxplot_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<BoxplotSpec> {
    reject_value_columns_option(options)?;

    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_series =
        parse_optional_column(schema, &options.chart_series_column, "chart_series_column")?;
    let explicit_y =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;

    if explicit_x.is_some() && explicit_series.is_some() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Boxplot supports at most one grouping column; specify either 'chart_x_column' or 'chart_series_column', not both",
        ));
    }
    for &y_idx in &explicit_y {
        if !is_numeric_type(&schema[y_idx].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Boxplot value column '{}' must be numeric, got {}",
                    schema[y_idx].name, schema[y_idx].data_type
                ),
            ));
        }
    }

    let explicit_group = explicit_x.or(explicit_series);
    if let Some(g) = explicit_group
        && explicit_y.contains(&g)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Column '{}' cannot be both the boxplot grouping column and in chart_y_columns",
                schema[g].name
            ),
        ));
    }

    let explicit_y_set: HashSet<usize> = explicit_y.iter().copied().collect();
    let group_col = if let Some(g) = explicit_group {
        Some(g)
    } else {
        let non_numeric: Vec<usize> = (0..schema.len())
            .filter(|&idx| {
                !explicit_y_set.contains(&idx) && !is_numeric_type(&schema[idx].data_type)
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
                        "Ambiguous boxplot column roles: multiple non-numeric columns ({names}); \
                         specify chart_x_column or chart_series_column"
                    ),
                ));
            }
        }
    };

    let value_cols = if !explicit_y.is_empty() {
        explicit_y
    } else {
        (0..schema.len())
            .filter(|&idx| group_col != Some(idx) && is_numeric_type(&schema[idx].data_type))
            .collect()
    };

    if value_cols.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Boxplot requires at least one numeric value column; specify chart_y_columns",
        ));
    }
    if group_col.is_none() && value_cols.len() > MAX_BOXES {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!(
                "Boxplot supports at most {MAX_BOXES} boxes, got {} value columns",
                value_cols.len()
            ),
        ));
    }

    Ok(BoxplotSpec {
        group_col,
        value_cols,
        heading: options.chart_heading.clone(),
    })
}

fn infer_candlestick_spec(
    schema: &[InputColumn],
    options: &FormatOptions,
) -> Result<CandlestickSpec> {
    reject_value_columns_option(options)?;
    if !options.chart_series_column.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Candlestick charts do not support 'chart_series_column'",
        ));
    }

    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_y =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;

    let (x_col, ohlc_cols) = if !explicit_y.is_empty() {
        if explicit_y.len() != 4 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Candlestick 'chart_y_columns' must specify exactly 4 numeric columns \
                     (open, high, low, close), got {}",
                    explicit_y.len()
                ),
            ));
        }
        for &y_idx in &explicit_y {
            if !is_numeric_type(&schema[y_idx].data_type) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "Candlestick OHLC column '{}' must be numeric, got {}",
                        schema[y_idx].name, schema[y_idx].data_type
                    ),
                ));
            }
        }
        if let Some(x) = explicit_x
            && explicit_y.contains(&x)
        {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Column '{}' cannot be both chart_x_column and in chart_y_columns",
                    schema[x].name
                ),
            ));
        }
        let x_col = explicit_x.or_else(|| (0..schema.len()).find(|idx| !explicit_y.contains(idx)));
        (
            x_col,
            [explicit_y[0], explicit_y[1], explicit_y[2], explicit_y[3]],
        )
    } else if let Some(x) = explicit_x {
        let numeric: Vec<usize> = (0..schema.len())
            .filter(|&idx| idx != x && is_numeric_type(&schema[idx].data_type))
            .collect();
        if numeric.len() != 4 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Candlestick requires 4 numeric OHLC columns (open, high, low, close), \
                     found {}; specify chart_y_columns = 'open,high,low,close'",
                    numeric.len()
                ),
            ));
        }
        (Some(x), [numeric[0], numeric[1], numeric[2], numeric[3]])
    } else if schema.len() == 4 && schema.iter().all(|c| is_numeric_type(&c.data_type)) {
        (None, [0, 1, 2, 3])
    } else if schema.len() == 5 {
        if (1..5).all(|idx| is_numeric_type(&schema[idx].data_type)) {
            (Some(0), [1, 2, 3, 4])
        } else {
            let non_numeric: Vec<usize> = (0..5)
                .filter(|&idx| !is_numeric_type(&schema[idx].data_type))
                .collect();
            if non_numeric.len() == 1 {
                let x = non_numeric[0];
                let ohlc: Vec<usize> = (0..5).filter(|&idx| idx != x).collect();
                (Some(x), [ohlc[0], ohlc[1], ohlc[2], ohlc[3]])
            } else {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "Candlestick requires 4 numeric OHLC columns (open, high, low, close) \
                     and an optional X column; specify chart_x_column and chart_y_columns",
                ));
            }
        }
    } else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Candlestick requires (x, open, high, low, close) or 4 numeric (open, high, low, close) \
             columns; specify chart_x_column and chart_y_columns = 'open,high,low,close'",
        ));
    };

    let (x_kind, x_label) = match x_col {
        Some(idx) => (
            classify_axis_kind(&schema[idx].data_type),
            schema[idx].name.clone(),
        ),
        None => (XAxisKind::Numeric, String::new()),
    };

    Ok(CandlestickSpec {
        x_col,
        x_kind,
        x_label,
        ohlc_cols,
        heading: options.chart_heading.clone(),
    })
}

fn infer_bubble_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<BubbleSpec> {
    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_y =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;
    let explicit_values =
        parse_column_list_checked(schema, &options.chart_value_columns, "chart_value_columns")?;
    let explicit_series =
        parse_optional_column(schema, &options.chart_series_column, "chart_series_column")?;

    if explicit_y.len() > 2 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Bubble chart supports at most two columns in 'chart_y_columns' (y, or y and size)",
        ));
    }
    if explicit_values.len() > 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Bubble chart supports at most one size column in 'chart_value_columns'",
        ));
    }
    if explicit_y.len() == 2 && !explicit_values.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Specify bubble size either as the second column of 'chart_y_columns' or in 'chart_value_columns', not both",
        ));
    }

    if let Some(x) = explicit_x
        && !is_numeric_or_time_type(&schema[x].data_type)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Bubble X column '{}' must be numeric or date/time, got {}",
                schema[x].name, schema[x].data_type
            ),
        ));
    }
    for &idx in &explicit_y {
        if !is_numeric_type(&schema[idx].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Bubble Y/size column '{}' must be numeric, got {}",
                    schema[idx].name, schema[idx].data_type
                ),
            ));
        }
    }
    for &idx in &explicit_values {
        if !is_numeric_type(&schema[idx].data_type) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Bubble size column '{}' must be numeric, got {}",
                    schema[idx].name, schema[idx].data_type
                ),
            ));
        }
    }

    let mut claimed: HashSet<usize> = HashSet::new();
    let mut claim_explicit = |idx: usize, setting: &str| -> Result<()> {
        if !claimed.insert(idx) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Column '{}' is assigned to multiple bubble chart roles (conflict in '{setting}')",
                    schema[idx].name
                ),
            ));
        }
        Ok(())
    };
    if let Some(x) = explicit_x {
        claim_explicit(x, "chart_x_column")?;
    }
    for &y in &explicit_y {
        claim_explicit(y, "chart_y_columns")?;
    }
    for &v in &explicit_values {
        claim_explicit(v, "chart_value_columns")?;
    }
    if let Some(s) = explicit_series {
        claim_explicit(s, "chart_series_column")?;
    }

    let x_col = if let Some(x) = explicit_x {
        x
    } else {
        let found = (0..schema.len())
            .find(|idx| !claimed.contains(idx) && is_numeric_or_time_type(&schema[*idx].data_type))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "Bubble chart requires a numeric or date/time X column; specify chart_x_column",
                )
            })?;
        claimed.insert(found);
        found
    };

    let y_col = if let Some(&y) = explicit_y.first() {
        y
    } else {
        let found = (0..schema.len())
            .find(|idx| !claimed.contains(idx) && is_numeric_type(&schema[*idx].data_type))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "Bubble chart requires a numeric Y column; specify chart_y_columns",
                )
            })?;
        claimed.insert(found);
        found
    };

    let size_col = if let Some(&sz) = explicit_values.first().or_else(|| explicit_y.get(1)) {
        sz
    } else {
        let found = (0..schema.len())
            .find(|idx| !claimed.contains(idx) && is_numeric_type(&schema[*idx].data_type))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "Bubble chart requires a numeric size column; specify chart_value_columns or a third numeric column",
                )
            })?;
        claimed.insert(found);
        found
    };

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
                        "Ambiguous bubble chart column roles: multiple non-numeric columns ({names}); \
                         specify chart_series_column"
                    ),
                ));
            }
        }
    };

    let x_kind = classify_axis_kind(&schema[x_col].data_type);
    Ok(BubbleSpec {
        x_col,
        x_kind,
        y_col,
        size_col,
        series_col,
        heading: options.chart_heading.clone(),
    })
}

fn infer_pie_spec(schema: &[InputColumn], options: &FormatOptions, donut: bool) -> Result<PieSpec> {
    let kind_name = if donut { "Donut" } else { "Pie" };
    let explicit_x = parse_optional_column(schema, &options.chart_x_column, "chart_x_column")?;
    let explicit_series =
        parse_optional_column(schema, &options.chart_series_column, "chart_series_column")?;
    let explicit_y =
        parse_column_list_checked(schema, &options.chart_y_columns, "chart_y_columns")?;
    let explicit_values =
        parse_column_list_checked(schema, &options.chart_value_columns, "chart_value_columns")?;

    if explicit_x.is_some() && explicit_series.is_some() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "{kind_name} chart uses at most one label column; specify either 'chart_x_column' or 'chart_series_column', not both"
            ),
        ));
    }
    if explicit_y.len() > 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{kind_name} chart supports at most one value column in 'chart_y_columns'"),
        ));
    }
    if explicit_values.len() > 1 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{kind_name} chart supports at most one value column in 'chart_value_columns'"),
        ));
    }
    if !explicit_y.is_empty() && !explicit_values.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Specify {kind_name} value column in either 'chart_y_columns' or 'chart_value_columns', not both"
            ),
        ));
    }

    let explicit_label = explicit_x.or(explicit_series);
    let explicit_val = explicit_y
        .first()
        .copied()
        .or_else(|| explicit_values.first().copied());

    if let (Some(l), Some(v)) = (explicit_label, explicit_val)
        && l == v
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Column '{}' cannot be both the {kind_name} label column and value column",
                schema[l].name
            ),
        ));
    }
    if let Some(v) = explicit_val
        && !is_numeric_type(&schema[v].data_type)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "{kind_name} value column '{}' must be numeric, got {}",
                schema[v].name, schema[v].data_type
            ),
        ));
    }

    let label_col = if let Some(l) = explicit_label {
        Some(l)
    } else if let Some(non_num) = (0..schema.len())
        .find(|&idx| explicit_val != Some(idx) && !is_numeric_type(&schema[idx].data_type))
    {
        Some(non_num)
    } else if schema.len() == 1 {
        None
    } else {
        (0..schema.len()).find(|&idx| explicit_val != Some(idx))
    };

    let value_col = if let Some(v) = explicit_val {
        v
    } else {
        (0..schema.len())
            .find(|&idx| label_col != Some(idx) && is_numeric_type(&schema[idx].data_type))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!(
                        "{kind_name} chart requires a numeric value column; specify chart_y_columns or chart_value_columns"
                    ),
                )
            })?
    };

    Ok(PieSpec {
        donut,
        label_col,
        value_col,
        heading: options.chart_heading.clone(),
    })
}

fn infer_sparkline_spec(schema: &[InputColumn], options: &FormatOptions) -> Result<SparklineSpec> {
    reject_value_columns_option(options)?;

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
                    "Sparkline Y column '{}' must be numeric, got {}",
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
    if let Some(x) = explicit_x
        && explicit_y.contains(&x)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "Column '{}' cannot be both chart_x_column and in chart_y_columns",
                schema[x].name
            ),
        ));
    }

    let explicit_y_set: HashSet<usize> = explicit_y.iter().copied().collect();

    // Determine optional ordering X column:
    // - explicit `chart_x_column`
    // - first unclaimed numeric/time column when `chart_y_columns` is explicitly provided
    // - leading date/time column
    // - leading numeric column when followed by a series column and at least one numeric Y column
    // Otherwise `None`, so `(y1, y2, ...)` plots every numeric column as its own sparkline.
    let x_col = if let Some(x) = explicit_x {
        Some(x)
    } else if !explicit_y.is_empty() {
        (0..schema.len()).find(|&idx| {
            !explicit_y_set.contains(&idx)
                && explicit_series != Some(idx)
                && is_numeric_or_time_type(&schema[idx].data_type)
        })
    } else if is_time_type(&schema[0].data_type) && explicit_series != Some(0) {
        Some(0)
    } else {
        let has_series_after_first = explicit_series.is_some_and(|s| s > 0)
            || (explicit_series.is_none()
                && (1..schema.len()).any(|idx| !is_numeric_type(&schema[idx].data_type)));
        let has_numeric_after_first = (1..schema.len())
            .any(|idx| explicit_series != Some(idx) && is_numeric_type(&schema[idx].data_type));
        if is_numeric_type(&schema[0].data_type)
            && explicit_series != Some(0)
            && has_series_after_first
            && has_numeric_after_first
        {
            Some(0)
        } else {
            None
        }
    };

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
                        "Ambiguous sparkline column roles: multiple non-numeric columns ({names}); \
                         specify chart_x_column, chart_y_columns, or chart_series_column"
                    ),
                ));
            }
        }
    };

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
            "Sparkline requires at least one numeric Y column; specify chart_y_columns",
        ));
    }
    if series_col.is_none() && y_cols.len() > MAX_SERIES {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!(
                "Sparkline supports at most {MAX_SERIES} series, got {} Y columns",
                y_cols.len()
            ),
        ));
    }

    let x_kind = match x_col {
        Some(idx) => classify_axis_kind(&schema[idx].data_type),
        None => XAxisKind::Numeric,
    };

    Ok(SparklineSpec {
        x_col,
        x_kind,
        y_cols,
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
    let eager_bar_limit = matches!(spec.requested_kind, ChartKind::Bar | ChartKind::StackedBar)
        || (spec.requested_kind == ChartKind::Auto && spec.x_kind == XAxisKind::Category);
    let reject_negative_y = matches!(
        spec.requested_kind,
        ChartKind::StackedBar | ChartKind::StackedArea
    );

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

        // 2. Extract valid Y values; reject negatives for stacked charts; skip row if none remain.
        state.valid_y_scratch.clear();
        for (y_pos, &y_idx) in spec.y_cols.iter().enumerate() {
            if let Some(y_val) = value_to_f64(&schema[y_idx].data_type, &row[y_idx]) {
                if reject_negative_y && y_val < 0.0 {
                    let kind_label = if spec.requested_kind == ChartKind::StackedBar {
                        "Stacked bar"
                    } else {
                        "Stacked area"
                    };
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "{kind_label} chart values cannot be negative (column '{}' has value {y_val})",
                            schema[y_idx].name
                        ),
                    ));
                }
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
        ChartKind::Area => StandardKind::Area,
        ChartKind::StackedBar => StandardKind::StackedBar,
        ChartKind::StackedArea => StandardKind::StackedArea,
        ChartKind::Step => StandardKind::Step,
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
        ChartKind::Heatmap
        | ChartKind::Histogram
        | ChartKind::Boxplot
        | ChartKind::Candlestick
        | ChartKind::Bubble
        | ChartKind::Pie
        | ChartKind::Donut
        | ChartKind::Sparkline => unreachable!("non-standard chart kind uses its own finish path"),
    };

    let series: Vec<SeriesData> = match kind {
        StandardKind::Bar | StandardKind::StackedBar => {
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
        StandardKind::Line | StandardKind::Area | StandardKind::Step => {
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
        StandardKind::StackedArea => {
            let mut out = Vec::with_capacity(non_empty.len());
            for acc in non_empty {
                let mut summed = sum_duplicate_bars(acc.points);
                summed.sort_by(|a, b| a.0.total_cmp(&b.0));
                out.push(SeriesData {
                    name: acc.name,
                    points: summed,
                });
            }
            out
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
            out[idx].1 = checked_add_bounded(out[idx].1, y);
        } else {
            let idx = out.len();
            index_by_x.insert(key, idx);
            out.push((x, y));
        }
    }
    out
}

fn checked_add_bounded(a: f64, b: f64) -> f64 {
    let sum = a + b;
    if sum.is_finite() && sum.abs() <= MAX_MAGNITUDE {
        sum
    } else {
        sum.signum() * MAX_MAGNITUDE
    }
}

/**
 * Compute linear-interpolation quantile `p` (`0.0..=1.0`) on a non-empty ascending slice.
 */
fn quantile_sorted(sorted: &[f64], p: f64) -> f64 {
    debug_assert!(!sorted.is_empty());
    if sorted.len() == 1 {
        return sorted[0];
    }
    let pos = p.clamp(0.0, 1.0) * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    let frac = pos - lo as f64;
    sorted[lo] + frac * (sorted[hi] - sorted[lo])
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

fn ingest_histogram_batch(
    schema: &[InputColumn],
    spec: &HistogramSpec,
    state: &mut HistogramState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
) -> Result<()> {
    for row in rows {
        let Some(v) = value_to_f64(&schema[spec.value_col].data_type, &row[spec.value_col]) else {
            continue;
        };

        let series_idx = match spec.series_col {
            None => 0,
            Some(s_idx) => {
                let label = value_to_category(&schema[s_idx].data_type, &row[s_idx], text_scratch);
                if let Some(&existing) = state.series_map.get(&label) {
                    existing
                } else {
                    let next = state.series_names.len();
                    if next >= MAX_SERIES {
                        return Err(Error::new(
                            ErrorCode::SqlLimitExceeded,
                            format!("Histogram exceeds maximum of {MAX_SERIES} series"),
                        ));
                    }
                    state.series_names.push(label.clone());
                    state.series_map.insert(label, next);
                    next
                }
            }
        };

        state.samples.push((v, series_idx));
    }
    Ok(())
}

fn finish_histogram(
    schema: &[InputColumn],
    spec: HistogramSpec,
    state: HistogramState,
) -> Option<ChartModel> {
    if state.samples.is_empty() {
        return None;
    }

    let mut data_min = f64::INFINITY;
    let mut data_max = f64::NEG_INFINITY;
    for &(v, _) in &state.samples {
        if v < data_min {
            data_min = v;
        }
        if v > data_max {
            data_max = v;
        }
    }

    let edges = if spec.requested_bins > 0 {
        HistogramEdges::from_range(data_min, data_max, spec.requested_bins, true)
    } else {
        let n = state.samples.len();
        let sturges = ((n as f64).log2().ceil() as usize + 1).clamp(5, 40);
        let target_bins = if n >= 4 && data_max > data_min {
            let mut sorted: Vec<f64> = state.samples.iter().map(|&(v, _)| v).collect();
            sorted.sort_by(f64::total_cmp);
            let iqr = quantile_sorted(&sorted, 0.75) - quantile_sorted(&sorted, 0.25);
            if iqr > 0.0 {
                let fd_width = 2.0 * iqr / (n as f64).cbrt();
                let fd_bins = ((data_max - data_min) / fd_width).ceil();
                if fd_bins.is_finite() && fd_bins >= 1.0 {
                    (fd_bins as usize).clamp(5, 40)
                } else {
                    sturges
                }
            } else {
                sturges
            }
        } else {
            sturges
        };
        HistogramEdges::from_range(data_min, data_max, target_bins, false)
    };

    let series_count = state.series_names.len().max(1);
    let mut bins: Vec<HistogramBin> = (0..edges.count)
        .map(|i| {
            let (start, end) = edges.bin_bounds(i);
            HistogramBin {
                start,
                end,
                counts: vec![0; series_count],
            }
        })
        .collect();

    for &(v, s_idx) in &state.samples {
        let idx = edges.bin_index(v);
        let s = s_idx.min(series_count - 1);
        bins[idx].counts[s] = bins[idx].counts[s].saturating_add(1);
    }

    let show_legend = state.series_names.len() > 1 || spec.series_col.is_some();
    Some(ChartModel {
        heading: spec.heading,
        show_legend,
        content: ChartContent::Histogram(HistogramChart {
            x_label: schema[spec.value_col].name.clone(),
            series_names: state.series_names,
            bins,
        }),
    })
}

fn ingest_boxplot_batch(
    schema: &[InputColumn],
    spec: &BoxplotSpec,
    state: &mut BoxplotState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
) -> Result<()> {
    for row in rows {
        state.valid_y_scratch.clear();
        for (v_pos, &v_idx) in spec.value_cols.iter().enumerate() {
            if let Some(v) = value_to_f64(&schema[v_idx].data_type, &row[v_idx]) {
                state.valid_y_scratch.push((v_pos, v));
            }
        }
        if state.valid_y_scratch.is_empty() {
            continue;
        }

        let group_label = spec
            .group_col
            .map(|g_idx| value_to_category(&schema[g_idx].data_type, &row[g_idx], text_scratch));

        for &(v_pos, v) in &state.valid_y_scratch {
            let box_idx = match &group_label {
                None => v_pos,
                Some(label) => {
                    let full_name = if spec.value_cols.len() == 1 {
                        label.clone()
                    } else {
                        format!("{label} ({})", schema[spec.value_cols[v_pos]].name)
                    };
                    if let Some(&existing) = state.group_map.get(&full_name) {
                        existing
                    } else {
                        let next = state.groups.len();
                        if next >= MAX_BOXES {
                            return Err(Error::new(
                                ErrorCode::SqlLimitExceeded,
                                format!("Boxplot exceeds maximum of {MAX_BOXES} boxes"),
                            ));
                        }
                        state.groups.push(BoxGroupAccum {
                            name: full_name.clone(),
                            values: Vec::new(),
                        });
                        state.group_map.insert(full_name, next);
                        next
                    }
                }
            };
            state.groups[box_idx].values.push(v);
        }
    }
    Ok(())
}

fn finish_boxplot(
    schema: &[InputColumn],
    spec: BoxplotSpec,
    state: BoxplotState,
) -> Option<ChartModel> {
    let mut boxes = Vec::with_capacity(state.groups.len());
    for mut group in state.groups {
        if group.values.is_empty() {
            continue;
        }
        group.values.sort_by(f64::total_cmp);
        let count = group.values.len();
        let min = group.values[0];
        let max = group.values[count - 1];
        let q1 = quantile_sorted(&group.values, 0.25);
        let median = quantile_sorted(&group.values, 0.5);
        let q3 = quantile_sorted(&group.values, 0.75);
        boxes.push(BoxSummary {
            name: group.name,
            min,
            q1,
            median,
            q3,
            max,
            count,
        });
    }
    if boxes.is_empty() {
        return None;
    }

    let group_label = spec
        .group_col
        .map(|idx| schema[idx].name.clone())
        .unwrap_or_default();
    let value_label = if spec.value_cols.len() == 1 {
        schema[spec.value_cols[0]].name.clone()
    } else {
        String::new()
    };

    Some(ChartModel {
        heading: spec.heading,
        show_legend: false,
        content: ChartContent::Boxplot(BoxplotChart {
            group_label,
            value_label,
            boxes,
        }),
    })
}

fn ingest_candlestick_batch(
    schema: &[InputColumn],
    spec: &CandlestickSpec,
    state: &mut CandlestickState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
    start_row: u64,
) -> Result<()> {
    let [open_col, high_col, low_col, close_col] = spec.ohlc_cols;
    for (offset, row) in rows.iter().enumerate() {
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

        let Some(open) = value_to_f64(&schema[open_col].data_type, &row[open_col]) else {
            continue;
        };
        let Some(high) = value_to_f64(&schema[high_col].data_type, &row[high_col]) else {
            continue;
        };
        let Some(low) = value_to_f64(&schema[low_col].data_type, &row[low_col]) else {
            continue;
        };
        let Some(close) = value_to_f64(&schema[close_col].data_type, &row[close_col]) else {
            continue;
        };

        if state.candles.len() >= MAX_BARS {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!("Candlestick chart exceeds maximum of {MAX_BARS} candles"),
            ));
        }

        let x_val = match numeric_x {
            Some(v) => v,
            None => {
                let x_idx = spec.x_col.expect("category X has a column");
                let cat = value_to_category(&schema[x_idx].data_type, &row[x_idx], text_scratch);
                let cat_idx = if let Some(&existing) = state.category_map.get(&cat) {
                    existing
                } else {
                    let next = state.categories.len();
                    state.categories.push(cat.clone());
                    state.category_map.insert(cat, next);
                    next
                };
                cat_idx as f64
            }
        };

        if let Some(prev_x) = state.last_x
            && x_val < prev_x
        {
            state.sorted = false;
        }
        state.last_x = Some(x_val);

        // Normalize wicks so high >= max(open, close) and low <= min(open, close).
        let wick_high = high.max(open).max(close);
        let wick_low = low.min(open).min(close);

        state.candles.push(Candle {
            x: x_val,
            open,
            high: wick_high,
            low: wick_low,
            close,
        });
    }
    Ok(())
}

fn finish_candlestick(spec: CandlestickSpec, mut state: CandlestickState) -> Option<ChartModel> {
    if state.candles.is_empty() {
        return None;
    }

    let sort_by_x = matches!(spec.x_kind, XAxisKind::Numeric | XAxisKind::Time { .. });
    if sort_by_x && !state.sorted {
        state.candles.sort_by(|a, b| a.x.total_cmp(&b.x));
    }

    Some(ChartModel {
        heading: spec.heading,
        show_legend: false,
        content: ChartContent::Candlestick(CandlestickChart {
            x_kind: spec.x_kind,
            x_label: spec.x_label,
            y_label: String::new(),
            categories: state.categories,
            candles: state.candles,
        }),
    })
}

fn ingest_bubble_batch(
    schema: &[InputColumn],
    spec: &BubbleSpec,
    state: &mut BubbleState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
) -> Result<()> {
    for row in rows {
        let x = match spec.x_kind {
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
            XAxisKind::Category => unreachable!("bubble X is always numeric or time"),
        };

        let Some(y) = value_to_f64(&schema[spec.y_col].data_type, &row[spec.y_col]) else {
            continue;
        };
        let Some(size) = value_to_f64(&schema[spec.size_col].data_type, &row[spec.size_col]) else {
            continue;
        };
        if size < 0.0 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Bubble size cannot be negative (column '{}' has value {size})",
                    schema[spec.size_col].name
                ),
            ));
        }

        let series_idx = match spec.series_col {
            None => 0,
            Some(s_idx) => {
                let label = value_to_category(&schema[s_idx].data_type, &row[s_idx], text_scratch);
                if let Some(&existing) = state.series_map.get(&label) {
                    existing
                } else {
                    let next = state.series.len();
                    if next >= MAX_SERIES {
                        return Err(Error::new(
                            ErrorCode::SqlLimitExceeded,
                            format!("Bubble chart exceeds maximum of {MAX_SERIES} series"),
                        ));
                    }
                    state.series.push(BubbleSeries {
                        name: label.clone(),
                        points: Vec::new(),
                    });
                    state.series_map.insert(label, next);
                    next
                }
            }
        };

        state.series[series_idx]
            .points
            .push(BubblePoint { x, y, size });
    }
    Ok(())
}

fn finish_bubble(
    schema: &[InputColumn],
    spec: BubbleSpec,
    state: BubbleState,
) -> Option<ChartModel> {
    let series: Vec<BubbleSeries> = state
        .series
        .into_iter()
        .filter(|s| !s.points.is_empty())
        .collect();
    if series.is_empty() {
        return None;
    }

    let show_legend = series.len() > 1 || spec.series_col.is_some();
    Some(ChartModel {
        heading: spec.heading,
        show_legend,
        content: ChartContent::Bubble(BubbleChart {
            x_kind: spec.x_kind,
            x_label: schema[spec.x_col].name.clone(),
            y_label: schema[spec.y_col].name.clone(),
            size_label: schema[spec.size_col].name.clone(),
            series,
        }),
    })
}

fn ingest_pie_batch(
    schema: &[InputColumn],
    spec: &PieSpec,
    state: &mut PieState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
    start_row: u64,
) -> Result<()> {
    let kind_name = if spec.donut { "Donut" } else { "Pie" };
    for (offset, row) in rows.iter().enumerate() {
        let Some(v) = value_to_f64(&schema[spec.value_col].data_type, &row[spec.value_col]) else {
            continue;
        };
        if v < 0.0 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "{kind_name} chart values cannot be negative (column '{}' has value {v})",
                    schema[spec.value_col].name
                ),
            ));
        }

        let label = match spec.label_col {
            Some(l_idx) => value_to_category(&schema[l_idx].data_type, &row[l_idx], text_scratch),
            None => format!("#{}", start_row + offset as u64 + 1),
        };

        if let Some(&idx) = state.slice_map.get(&label) {
            state.slices[idx].value = checked_add_bounded(state.slices[idx].value, v);
        } else {
            let next = state.slices.len();
            if next >= MAX_SERIES {
                return Err(Error::new(
                    ErrorCode::SqlLimitExceeded,
                    format!("{kind_name} chart exceeds maximum of {MAX_SERIES} slices"),
                ));
            }
            state.slices.push(PieSlice {
                name: label.clone(),
                value: v,
            });
            state.slice_map.insert(label, next);
        }
    }
    Ok(())
}

fn finish_pie(schema: &[InputColumn], spec: PieSpec, state: PieState) -> Option<ChartModel> {
    if state.slices.is_empty() {
        return None;
    }

    let total = state
        .slices
        .iter()
        .fold(0.0_f64, |acc, slice| checked_add_bounded(acc, slice.value));
    if total <= 0.0 {
        return None;
    }

    let label_name = spec
        .label_col
        .map(|idx| schema[idx].name.clone())
        .unwrap_or_default();
    let value_name = schema[spec.value_col].name.clone();

    Some(ChartModel {
        heading: spec.heading,
        show_legend: true,
        content: ChartContent::Pie(PieChart {
            donut: spec.donut,
            label_name,
            value_name,
            total,
            slices: state.slices,
        }),
    })
}

fn ingest_sparkline_batch(
    schema: &[InputColumn],
    spec: &SparklineSpec,
    state: &mut SparklineState,
    text_scratch: &mut Vec<u8>,
    rows: &[coordinator_types::Row],
    start_row: u64,
) -> Result<()> {
    for (offset, row) in rows.iter().enumerate() {
        let order_x = match (spec.x_col, spec.x_kind) {
            (None, _) | (Some(_), XAxisKind::Category) => (start_row + offset as u64 + 1) as f64,
            (Some(x_idx), XAxisKind::Numeric) => {
                match value_to_f64(&schema[x_idx].data_type, &row[x_idx]) {
                    Some(v) => v,
                    None => continue,
                }
            }
            (Some(x_idx), XAxisKind::Time { .. }) => {
                match time_to_secs(&schema[x_idx].data_type, &row[x_idx]) {
                    Some(v) => v,
                    None => continue,
                }
            }
        };

        state.valid_y_scratch.clear();
        for (y_pos, &y_idx) in spec.y_cols.iter().enumerate() {
            if let Some(y_val) = value_to_f64(&schema[y_idx].data_type, &row[y_idx]) {
                state.valid_y_scratch.push((y_pos, y_val));
            }
        }
        if state.valid_y_scratch.is_empty() {
            continue;
        }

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
                                format!("Sparkline exceeds maximum of {MAX_SERIES} series"),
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
                && order_x < prev_x
            {
                acc.sorted = false;
            }
            acc.last_x = Some(order_x);
            acc.points.push((order_x, y_val));
        }
    }
    Ok(())
}

fn finish_sparkline(spec: SparklineSpec, state: SparklineState) -> Option<ChartModel> {
    let sort_by_x =
        spec.x_col.is_some() && matches!(spec.x_kind, XAxisKind::Numeric | XAxisKind::Time { .. });
    let mut series = Vec::with_capacity(state.series.len());

    for mut acc in state.series {
        if acc.points.is_empty() {
            continue;
        }
        if sort_by_x && !acc.sorted {
            acc.points.sort_by(|a, b| a.0.total_cmp(&b.0));
        }
        let values: Vec<f64> = acc.points.into_iter().map(|(_, y)| y).collect();
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for &v in &values {
            if v < min {
                min = v;
            }
            if v > max {
                max = v;
            }
        }
        let last = *values.last().expect("non-empty sparkline series");
        series.push(SparklineSeries {
            name: acc.name,
            values,
            min,
            max,
            last,
        });
    }

    if series.is_empty() {
        return None;
    }

    Some(ChartModel {
        heading: spec.heading,
        show_legend: false,
        content: ChartContent::Sparkline(SparklineChart { series }),
    })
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
    let normalized = if num == 0.0 { 0.0 } else { num };
    (normalized.is_finite() && normalized.abs() <= MAX_MAGNITUDE).then_some(normalized)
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
    fn heatmap_bin_bounds_large_weight_sums_without_overflow() {
        let hm = HeatmapChart {
            x_kind: XAxisKind::Numeric,
            x_label: "x".to_owned(),
            y_axis: HeatmapYAxis::SingleStripe,
            value_label: String::new(),
            series_names: vec!["a".to_owned(), "b".to_owned()],
            samples: vec![
                HeatmapSample {
                    x: 1.0,
                    y: HeatmapYVal::None,
                    series_idx: 0,
                    weight: MAX_MAGNITUDE,
                },
                HeatmapSample {
                    x: 1.0,
                    y: HeatmapYVal::None,
                    series_idx: 0,
                    weight: MAX_MAGNITUDE,
                },
                HeatmapSample {
                    x: 1.0,
                    y: HeatmapYVal::None,
                    series_idx: 1,
                    weight: MAX_MAGNITUDE,
                },
            ],
        };
        let binned = hm.bin(10, 10);
        assert!(binned.max_cell_total.is_finite());
        assert_eq!(binned.max_cell_total, MAX_MAGNITUDE);
        let total = binned.cell_total(0, 0);
        assert!(total.is_finite());
        assert_eq!(total, MAX_MAGNITUDE);
        assert_eq!(total / binned.max_cell_total, 1.0);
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

    #[test]
    fn area_step_stacked_bar_and_stacked_area_collect_and_validate() {
        let schema = vec![col("x", "Int64"), col("a", "Float64"), col("b", "Float64")];
        let rows = vec![
            vec![Value::Int64(2), Value::Float64(4.0), Value::Float64(6.0)],
            vec![Value::Int64(1), Value::Float64(3.0), Value::Float64(2.0)],
            vec![Value::Int64(2), Value::Float64(1.0), Value::Float64(2.0)],
        ];

        for (kind, expected) in [
            (ChartKind::Area, ResolvedKind::Area),
            (ChartKind::Step, ResolvedKind::Step),
            (ChartKind::StackedBar, ResolvedKind::StackedBar),
            (ChartKind::StackedArea, ResolvedKind::StackedArea),
        ] {
            let opts = FormatOptions {
                chart_kind: kind,
                ..Default::default()
            };
            let mut collector = ChartCollector::new(&schema, &opts).unwrap();
            collector
                .push_batch(OutputBatch::new(&schema, &rows).unwrap())
                .unwrap();
            let model = collector.finish().unwrap().unwrap();
            assert_eq!(model.resolved_kind(), expected);
            let ChartContent::Standard(std) = model.content else {
                panic!("expected standard chart");
            };
            assert_eq!(std.series.len(), 2);
            match kind {
                ChartKind::Area | ChartKind::Step => {
                    assert_eq!(std.series[0].points[0], (1.0, 3.0));
                }
                ChartKind::StackedBar => {
                    assert_eq!(std.series[0].points, vec![(2.0, 5.0), (1.0, 3.0)]);
                    assert_eq!(std.stacked_y_bounds(), Some((0.0, 13.0)));
                }
                ChartKind::StackedArea => {
                    assert_eq!(std.series[0].points, vec![(1.0, 3.0), (2.0, 5.0)]);
                    assert_eq!(std.stacked_y_bounds(), Some((0.0, 13.0)));
                }
                _ => unreachable!(),
            }
        }

        for kind in [ChartKind::StackedBar, ChartKind::StackedArea] {
            let opts = FormatOptions {
                chart_kind: kind,
                ..Default::default()
            };
            let mut collector = ChartCollector::new(&schema, &opts).unwrap();
            let err = collector
                .push_batch(
                    OutputBatch::new(
                        &schema,
                        &[vec![
                            Value::Int64(1),
                            Value::Float64(-0.5),
                            Value::Float64(2.0),
                        ]],
                    )
                    .unwrap(),
                )
                .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn histogram_bins_auto_explicit_and_multi_series() {
        let schema = vec![col("grp", "String"), col("latency", "Float64")];
        let rows = vec![
            vec![Value::string("a"), Value::Float64(10.0)],
            vec![Value::string("a"), Value::Float64(20.0)],
            vec![Value::string("b"), Value::Float64(30.0)],
            vec![Value::string("b"), Value::Float64(50.0)],
            vec![Value::string("a"), Value::Float64(f64::NAN)],
        ];
        let opts = FormatOptions {
            chart_kind: ChartKind::Histogram,
            chart_bins: 4,
            ..Default::default()
        };
        let mut collector = ChartCollector::new(&schema, &opts).unwrap();
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Histogram);
        assert!(model.show_legend);
        let ChartContent::Histogram(hist) = model.content else {
            panic!("expected histogram");
        };
        assert_eq!(hist.x_label, "latency");
        assert_eq!(hist.series_names, vec!["a", "b"]);
        assert_eq!(hist.bins.len(), 4);
        let total_count: u64 = hist
            .bins
            .iter()
            .flat_map(|b| b.counts.iter().copied())
            .sum();
        assert_eq!(total_count, 4);
    }

    #[test]
    fn boxplot_supports_grouped_and_multi_column_modes() {
        let grouped_schema = vec![col("team", "String"), col("score", "Float64")];
        let grouped_rows = vec![
            vec![Value::string("red"), Value::Float64(1.0)],
            vec![Value::string("red"), Value::Float64(2.0)],
            vec![Value::string("red"), Value::Float64(3.0)],
            vec![Value::string("red"), Value::Float64(4.0)],
            vec![Value::string("red"), Value::Float64(5.0)],
            vec![Value::string("blue"), Value::Float64(10.0)],
        ];
        let opts = FormatOptions {
            chart_kind: ChartKind::Boxplot,
            ..Default::default()
        };
        let mut collector = ChartCollector::new(&grouped_schema, &opts).unwrap();
        collector
            .push_batch(OutputBatch::new(&grouped_schema, &grouped_rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Boxplot);
        let ChartContent::Boxplot(bp) = model.content else {
            panic!("expected boxplot");
        };
        assert_eq!(bp.group_label, "team");
        assert_eq!(bp.value_label, "score");
        assert_eq!(bp.boxes.len(), 2);
        assert_eq!(bp.boxes[0].min, 1.0);
        assert_eq!(bp.boxes[0].q1, 2.0);
        assert_eq!(bp.boxes[0].median, 3.0);
        assert_eq!(bp.boxes[0].q3, 4.0);
        assert_eq!(bp.boxes[0].max, 5.0);
        assert_eq!(bp.boxes[0].count, 5);
        assert_eq!(bp.boxes[1].median, 10.0);
        assert_eq!(bp.boxes[1].count, 1);

        let wide_schema = vec![col("p50", "Float64"), col("p99", "Float64")];
        let wide_rows = vec![
            vec![Value::Float64(10.0), Value::Float64(50.0)],
            vec![Value::Float64(20.0), Value::Float64(70.0)],
        ];
        let mut wide_collector = ChartCollector::new(&wide_schema, &opts).unwrap();
        wide_collector
            .push_batch(OutputBatch::new(&wide_schema, &wide_rows).unwrap())
            .unwrap();
        let ChartContent::Boxplot(wide_bp) = wide_collector.finish().unwrap().unwrap().content
        else {
            panic!("expected boxplot");
        };
        assert!(wide_bp.group_label.is_empty());
        assert_eq!(wide_bp.boxes.len(), 2);
        assert_eq!(wide_bp.boxes[0].name, "p50");
        assert_eq!(wide_bp.boxes[1].name, "p99");
    }

    #[test]
    fn candlestick_normalizes_wicks_sorts_by_x_and_supports_four_columns() {
        let schema = vec![
            col("t", "Int64"),
            col("open", "Float64"),
            col("high", "Float64"),
            col("low", "Float64"),
            col("close", "Float64"),
        ];
        let rows = vec![
            vec![
                Value::Int64(2),
                Value::Float64(10.0),
                Value::Float64(11.0),
                Value::Float64(12.0),
                Value::Float64(15.0),
            ],
            vec![
                Value::Int64(1),
                Value::Float64(20.0),
                Value::Float64(25.0),
                Value::Float64(18.0),
                Value::Float64(22.0),
            ],
        ];
        let opts = FormatOptions {
            chart_kind: ChartKind::Candlestick,
            ..Default::default()
        };
        let mut collector = ChartCollector::new(&schema, &opts).unwrap();
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Candlestick);
        let ChartContent::Candlestick(cs) = model.content else {
            panic!("expected candlestick");
        };
        assert_eq!(cs.candles.len(), 2);
        assert_eq!(cs.candles[0].x, 1.0);
        assert_eq!(cs.candles[1].x, 2.0);
        // Wicks normalized to encompass open and close.
        assert_eq!(cs.candles[1].high, 15.0);
        assert_eq!(cs.candles[1].low, 10.0);

        // 4 numeric columns use implicit 1..N X coordinates.
        let four_schema = vec![
            col("o", "Float64"),
            col("h", "Float64"),
            col("l", "Float64"),
            col("c", "Float64"),
        ];
        let mut c4 = ChartCollector::new(&four_schema, &opts).unwrap();
        c4.push_batch(
            OutputBatch::new(
                &four_schema,
                &[vec![
                    Value::Float64(1.0),
                    Value::Float64(2.0),
                    Value::Float64(0.5),
                    Value::Float64(1.5),
                ]],
            )
            .unwrap(),
        )
        .unwrap();
        let ChartContent::Candlestick(cs4) = c4.finish().unwrap().unwrap().content else {
            panic!("expected candlestick");
        };
        assert_eq!(cs4.candles[0].x, 1.0);
    }

    #[test]
    fn bubble_resolves_roles_and_rejects_negative_size() {
        let schema = vec![
            col("x", "Float64"),
            col("y", "Float64"),
            col("sz", "Float64"),
            col("grp", "String"),
        ];
        let opts = FormatOptions {
            chart_kind: ChartKind::Bubble,
            chart_value_columns: "sz".to_owned(),
            ..Default::default()
        };
        let mut collector = ChartCollector::new(&schema, &opts).unwrap();
        let rows = vec![
            vec![
                Value::Float64(-2.0),
                Value::Float64(-5.0),
                Value::Float64(10.0),
                Value::string("east"),
            ],
            vec![
                Value::Float64(3.0),
                Value::Float64(4.0),
                Value::Float64(0.0),
                Value::string("west"),
            ],
        ];
        collector
            .push_batch(OutputBatch::new(&schema, &rows).unwrap())
            .unwrap();
        let model = collector.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Bubble);
        let ChartContent::Bubble(b) = model.content else {
            panic!("expected bubble chart");
        };
        assert_eq!(b.size_label, "sz");
        assert_eq!(b.series.len(), 2);
        assert_eq!(b.size_bounds(), Some((0.0, 10.0)));

        let mut bad = ChartCollector::new(&schema, &opts).unwrap();
        let err = bad
            .push_batch(
                OutputBatch::new(
                    &schema,
                    &[vec![
                        Value::Float64(1.0),
                        Value::Float64(2.0),
                        Value::Float64(-1.0),
                        Value::string("east"),
                    ]],
                )
                .unwrap(),
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    #[test]
    fn pie_and_donut_sum_duplicates_and_reject_negatives() {
        let schema = vec![col("label", "String"), col("amount", "Float64")];
        let rows = vec![
            vec![Value::string("a"), Value::Float64(25.0)],
            vec![Value::string("b"), Value::Float64(50.0)],
            vec![Value::string("a"), Value::Float64(25.0)],
        ];
        for (kind, is_donut) in [(ChartKind::Pie, false), (ChartKind::Donut, true)] {
            let opts = FormatOptions {
                chart_kind: kind,
                chart_value_columns: "amount".to_owned(),
                ..Default::default()
            };
            let mut collector = ChartCollector::new(&schema, &opts).unwrap();
            collector
                .push_batch(OutputBatch::new(&schema, &rows).unwrap())
                .unwrap();
            let model = collector.finish().unwrap().unwrap();
            assert_eq!(
                model.resolved_kind(),
                if is_donut {
                    ResolvedKind::Donut
                } else {
                    ResolvedKind::Pie
                }
            );
            let ChartContent::Pie(pie) = model.content else {
                panic!("expected pie chart");
            };
            assert_eq!(pie.donut, is_donut);
            assert_eq!(pie.total, 100.0);
            assert_eq!(pie.slices.len(), 2);
            assert_eq!(pie.slices[0].name, "a");
            assert_eq!(pie.slices[0].value, 50.0);
            assert_eq!(pie.slices[1].name, "b");
            assert_eq!(pie.slices[1].value, 50.0);
        }

        // Single numeric column generates synthetic #1, #2 labels.
        let single_schema = vec![col("v", "Float64")];
        let single_opts = FormatOptions {
            chart_kind: ChartKind::Pie,
            ..Default::default()
        };
        let mut c1 = ChartCollector::new(&single_schema, &single_opts).unwrap();
        c1.push_batch(
            OutputBatch::new(
                &single_schema,
                &[vec![Value::Float64(10.0)], vec![Value::Float64(30.0)]],
            )
            .unwrap(),
        )
        .unwrap();
        let ChartContent::Pie(p1) = c1.finish().unwrap().unwrap().content else {
            panic!("expected pie chart");
        };
        assert_eq!(p1.slices[0].name, "#1");
        assert_eq!(p1.slices[1].name, "#2");

        // Negative values rejected.
        let mut bad = ChartCollector::new(&schema, &single_opts).unwrap();
        let err = bad
            .push_batch(
                OutputBatch::new(&schema, &[vec![Value::string("a"), Value::Float64(-5.0)]])
                    .unwrap(),
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
    }

    #[test]
    fn sparkline_supports_wide_and_long_forms_and_computes_stats() {
        let opts = FormatOptions {
            chart_kind: ChartKind::Sparkline,
            ..Default::default()
        };

        // Wide form (y1, y2) with no explicit X plots each numeric column as a sparkline.
        let wide_schema = vec![col("cpu", "Float64"), col("mem", "Float64")];
        let wide_rows = vec![
            vec![Value::Float64(10.0), Value::Float64(50.0)],
            vec![Value::Float64(30.0), Value::Float64(40.0)],
            vec![Value::Float64(20.0), Value::Float64(60.0)],
        ];
        let mut c_wide = ChartCollector::new(&wide_schema, &opts).unwrap();
        c_wide
            .push_batch(OutputBatch::new(&wide_schema, &wide_rows).unwrap())
            .unwrap();
        let model = c_wide.finish().unwrap().unwrap();
        assert_eq!(model.resolved_kind(), ResolvedKind::Sparkline);
        let ChartContent::Sparkline(sp) = model.content else {
            panic!("expected sparkline");
        };
        assert_eq!(sp.series.len(), 2);
        assert_eq!(sp.series[0].name, "cpu");
        assert_eq!(sp.series[0].values, vec![10.0, 30.0, 20.0]);
        assert_eq!(
            (sp.series[0].min, sp.series[0].max, sp.series[0].last),
            (10.0, 30.0, 20.0)
        );

        // Long form (x, series, y) sorts by x within each series.
        let long_schema = vec![
            col("t", "Int64"),
            col("host", "String"),
            col("load", "Float64"),
        ];
        let long_rows = vec![
            vec![Value::Int64(2), Value::string("web1"), Value::Float64(4.0)],
            vec![Value::Int64(1), Value::string("web1"), Value::Float64(1.0)],
            vec![Value::Int64(1), Value::string("web2"), Value::Float64(9.0)],
        ];
        let mut c_long = ChartCollector::new(&long_schema, &opts).unwrap();
        c_long
            .push_batch(OutputBatch::new(&long_schema, &long_rows).unwrap())
            .unwrap();
        let ChartContent::Sparkline(sp_long) = c_long.finish().unwrap().unwrap().content else {
            panic!("expected sparkline");
        };
        assert_eq!(sp_long.series.len(), 2);
        assert_eq!(sp_long.series[0].name, "web1");
        assert_eq!(sp_long.series[0].values, vec![1.0, 4.0]);
        assert_eq!(sp_long.series[0].last, 4.0);
    }
}
