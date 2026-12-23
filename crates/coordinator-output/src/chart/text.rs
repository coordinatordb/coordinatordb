/*!
 * Pure Unicode terminal text renderer for [`ChartModel`].
 *
 * Renders all chart families (`line`, `area`, `step`, `stacked_area`, `bar`,
 * `stacked_bar`, `scatter`, `heatmap`, `histogram`, `boxplot`, `candlestick`,
 * `bubble`, `pie`, `donut`, and `sparkline`) using crisp Unicode box-drawing,
 * Braille, block, shade, and circle glyphs with optional 24-bit ANSI colors.
 */

use std::fmt::Write as _;
use std::io::Write;
use std::iter::repeat_n;

use coordinator_fileformat::options::FormatOptions;
use coordinator_types::Result;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::model::{
    BinnedHeatmap, BoxplotChart, BubbleChart, Candle, CandlestickChart, ChartContent, ChartModel,
    DEFAULT_TEXT_COLS, DEFAULT_TEXT_ROWS, HeatmapChart, HeatmapYAxis, HistogramChart, PieChart,
    SparklineChart, StandardChart, StandardKind, TerminalContext, XAxisKind, resolve_color,
};
use super::ticks::{
    AxisTicks, HeatmapAxisBins, Tick, format_time_value, format_value, numeric_ticks, time_ticks,
};

/** Minimum plot width in character cells for standard charts. */
const MIN_PLOT_WIDTH: usize = 8;
/** Minimum plot height in lines (accommodates at least two Y-axis tick labels). */
const MIN_PLOT_HEIGHT: usize = 2;
/** Upper safety bound on explicit terminal dimensions to prevent excessive allocations. */
const MAX_DIMENSION: usize = 10_000;

/** Unicode axis and legend glyphs. */
const AXIS_V: char = '│';
const AXIS_H: char = '─';
const TICK_Y: char = '┤';
const TICK_X: char = '┬';
const CORNER: char = '└';
const SWATCH: char = '■';

/** Horizontal Unicode eighth-blocks from 1/8 to 8/8. */
const H_BLOCKS: [char; 8] = ['▏', '▎', '▍', '▌', '▋', '▊', '▉', '█'];
/** Vertical Unicode eighth-blocks from 1/8 to 8/8. */
const V_BLOCKS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
/** Monochrome Unicode 4-level heatmap density ramp (low to high). */
const SHADE_RAMP: [char; 4] = ['░', '▒', '▓', '█'];
/** Distinct monochrome shade blocks cycled per series in stacked charts and pie/donut. */
const STACK_SHADES: [char; 4] = ['█', '▓', '▒', '░'];
/** Bubble marker glyphs ordered from smallest to largest normalized size. */
const BUBBLE_GLYPHS: [char; 4] = ['·', '○', '◉', '●'];

/** Blank Braille cell (`U+2800`) used before drawn Braille dots for font alignment. */
const BRAILLE_BLANK: char = '\u{2800}';
/** Sub-pixel width of one Braille character cell. */
const BRAILLE_SUB_X: usize = 2;
/** Sub-pixel height of one Braille character cell. */
const BRAILLE_SUB_Y: usize = 4;
/** Braille dot bitmasks indexed by `[sub_row][sub_col]` inside each 2×4 cell. */
const BRAILLE_BITS: [[u8; 2]; 4] = [[0x01, 0x08], [0x02, 0x10], [0x04, 0x20], [0x40, 0x80]];

/** Dark base surface RGB over which colored heatmap tiles are blended. */
const HEATMAP_SURFACE_RGB: (f64, f64, f64) = (22.0, 27.0, 34.0);
/** Minimum blend factor for any non-empty heatmap tile so it stands out from empty cells. */
const HEATMAP_MIN_ALPHA: f64 = 0.22;

/** Candlestick RGB colors for bullish (`close >= open`), bearish, and doji candles. */
const BULL_RGB: (u8, u8, u8) = (46, 160, 67);
const BEAR_RGB: (u8, u8, u8) = (248, 81, 73);
const DOJI_RGB: (u8, u8, u8) = (186, 176, 172);

/** High-contrast 24-bit RGB series palette, cycled when series exceed its length. */
const PALETTE: &[(u8, u8, u8)] = &[
    (78, 161, 243),  // blue
    (242, 142, 43),  // orange
    (89, 161, 79),   // green
    (225, 87, 89),   // red
    (176, 122, 161), // purple
    (118, 183, 178), // teal
    (237, 201, 72),  // yellow
    (255, 157, 167), // pink
    (156, 117, 95),  // brown
    (186, 176, 172), // warm gray
];

/**
 * Render an optional [`ChartModel`] as pure Unicode terminal text into `out`.
 *
 * When `model` is `None`, nothing is written and `Ok(())` is returned. Terminal width,
 * height, and ANSI color emission are resolved from `options` and `ctx`.
 *
 * # Returns
 *
 * `Ok(())` once the full text chart has been written to `out`.
 *
 * # Errors
 *
 * Propagates any `IO_ERROR` returned by `out.write_all`.
 */
pub fn render_text(
    model: Option<&ChartModel>,
    options: &FormatOptions,
    ctx: TerminalContext,
    out: &mut dyn Write,
) -> Result<()> {
    let Some(model) = model else {
        return Ok(());
    };

    let config = RenderConfig::from_options(options, ctx);
    let mut buf = String::new();

    match &model.content {
        ChartContent::Standard(chart) => match chart.kind {
            StandardKind::Line | StandardKind::Scatter | StandardKind::Area => {
                render_line_scatter_or_area(model, chart, config, &mut buf);
            }
            StandardKind::Step => {
                render_step(model, chart, config, &mut buf);
            }
            StandardKind::StackedArea => {
                render_stacked_area(model, chart, config, &mut buf);
            }
            StandardKind::Bar => match chart.x_kind {
                XAxisKind::Category => render_horizontal_bars(model, chart, config, &mut buf),
                XAxisKind::Numeric | XAxisKind::Time { .. } => {
                    render_vertical_bars(model, chart, config, &mut buf);
                }
            },
            StandardKind::StackedBar => match chart.x_kind {
                XAxisKind::Category => {
                    render_horizontal_stacked_bars(model, chart, config, &mut buf);
                }
                XAxisKind::Numeric | XAxisKind::Time { .. } => {
                    render_vertical_stacked_bars(model, chart, config, &mut buf);
                }
            },
        },
        ChartContent::Heatmap(chart) => {
            render_heatmap(model, chart, options, config, &mut buf);
        }
        ChartContent::Histogram(chart) => {
            render_histogram(model, chart, config, &mut buf);
        }
        ChartContent::Boxplot(chart) => {
            render_boxplot(model, chart, config, &mut buf);
        }
        ChartContent::Candlestick(chart) => {
            render_candlestick(model, chart, config, &mut buf);
        }
        ChartContent::Bubble(chart) => {
            render_bubble(model, chart, config, &mut buf);
        }
        ChartContent::Pie(chart) => {
            render_pie_or_donut(model, chart, config, &mut buf);
        }
        ChartContent::Sparkline(chart) => {
            render_sparkline(model, chart, config, &mut buf);
        }
    }

    if !buf.is_empty() {
        out.write_all(buf.as_bytes())?;
    }
    Ok(())
}

/* -------------------------------------------------------------------------- */
/* Configuration, color, and text helpers                                     */
/* -------------------------------------------------------------------------- */

#[derive(Clone, Copy, Debug)]
struct RenderConfig {
    cols: usize,
    rows: usize,
    color: bool,
}

impl RenderConfig {
    fn from_options(options: &FormatOptions, ctx: TerminalContext) -> Self {
        let cols = if options.chart_text_cols == 0 {
            ctx.cols.unwrap_or(DEFAULT_TEXT_COLS)
        } else {
            usize::try_from(options.chart_text_cols).unwrap_or(DEFAULT_TEXT_COLS)
        }
        .clamp(MIN_PLOT_WIDTH + 4, MAX_DIMENSION);

        let rows = if options.chart_text_rows == 0 {
            ctx.rows
                .map(|r| (r / 2).clamp(12, 28))
                .unwrap_or(DEFAULT_TEXT_ROWS)
        } else {
            usize::try_from(options.chart_text_rows).unwrap_or(DEFAULT_TEXT_ROWS)
        }
        .clamp(MIN_PLOT_HEIGHT + 3, MAX_DIMENSION);

        let color = resolve_color(options, ctx);
        Self { cols, rows, color }
    }
}

fn series_rgb(series_idx: usize) -> (u8, u8, u8) {
    PALETTE[series_idx % PALETTE.len()]
}

fn stack_shade(series_idx: usize) -> char {
    STACK_SHADES[series_idx % STACK_SHADES.len()]
}

fn push_fg(out: &mut String, (r, g, b): (u8, u8, u8)) {
    let _ = write!(out, "\x1b[38;2;{r};{g};{b}m");
}

fn push_bg(out: &mut String, (r, g, b): (u8, u8, u8)) {
    let _ = write!(out, "\x1b[48;2;{r};{g};{b}m");
}

fn push_reset(out: &mut String) {
    out.push_str("\x1b[0m");
}

fn push_spaces(out: &mut String, count: usize) {
    out.extend(repeat_n(' ', count));
}

/** Replace control characters so labels stay single-line and never corrupt alignment. */
fn sanitize_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_control() {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}

fn display_width(text: &str) -> usize {
    text.width()
}

/** Truncate `text` so its terminal display width does not exceed `max_width`. */
fn truncate_to_width(text: &str, max_width: usize) -> String {
    if display_width(text) <= max_width {
        return text.to_owned();
    }
    if max_width == 0 {
        return String::new();
    }
    let ellipsis = '…';
    let ellipsis_w = ellipsis.width().unwrap_or(1);
    let budget = if max_width > ellipsis_w {
        max_width - ellipsis_w
    } else {
        max_width
    };
    let mut out = String::new();
    let mut used = 0usize;
    for ch in text.chars() {
        let w = ch.width().unwrap_or(0);
        if used + w > budget {
            break;
        }
        out.push(ch);
        used += w;
    }
    if max_width > ellipsis_w {
        out.push(ellipsis);
    }
    out
}

fn write_heading(buf: &mut String, heading: &str, total_width: usize) {
    let clean = sanitize_label(heading);
    let trimmed = clean.trim();
    if trimmed.is_empty() {
        return;
    }
    let w = display_width(trimmed);
    let pad = total_width.saturating_sub(w) / 2;
    push_spaces(buf, pad);
    buf.push_str(trimmed);
    buf.push('\n');
}

/** Format wrapped legend lines using standard `■` swatches. */
fn format_legend_lines(
    names: &[String],
    max_width: usize,
    indent: usize,
    config: RenderConfig,
) -> Vec<String> {
    format_legend_lines_inner(names, max_width, indent, config, false)
}

/**
 * Format wrapped legend lines using stacked shade swatches (`█`, `▓`, `▒`, `░`) in
 * monochrome mode and colored `█` swatches when ANSI color is enabled.
 */
fn format_shaded_legend_lines(
    names: &[String],
    max_width: usize,
    indent: usize,
    config: RenderConfig,
) -> Vec<String> {
    format_legend_lines_inner(names, max_width, indent, config, true)
}

fn format_legend_lines_inner(
    names: &[String],
    max_width: usize,
    indent: usize,
    config: RenderConfig,
    shaded: bool,
) -> Vec<String> {
    if names.is_empty() {
        return Vec::new();
    }
    let line_budget = max_width.saturating_sub(indent).max(MIN_PLOT_WIDTH);
    let mut lines = Vec::new();
    let mut current = String::new();
    let mut current_w = 0usize;

    for (idx, raw_name) in names.iter().enumerate() {
        let swatch = if shaded {
            if config.color {
                '█'
            } else {
                stack_shade(idx)
            }
        } else {
            SWATCH
        };
        let swatch_w = swatch.width().unwrap_or(1);
        let clean = sanitize_label(raw_name);
        let item_w = swatch_w + 1 + display_width(&clean);
        let sep_w = if current_w == 0 { 0 } else { 2 };
        if current_w > 0 && current_w + sep_w + item_w > line_budget {
            lines.push(std::mem::take(&mut current));
            current_w = 0;
        }
        if current_w == 0 {
            push_spaces(&mut current, indent);
        } else {
            current.push_str("  ");
            current_w += 2;
        }
        if config.color {
            push_fg(&mut current, series_rgb(idx));
            current.push(swatch);
            push_reset(&mut current);
        } else {
            current.push(swatch);
        }
        current.push(' ');
        current.push_str(&clean);
        current_w += item_w;
    }
    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

fn write_y_label(buf: &mut String, y_label: &str, y_tick_w: usize) {
    let clean = sanitize_label(y_label);
    let trimmed = clean.trim();
    if trimmed.is_empty() {
        return;
    }
    let w = display_width(trimmed);
    if w < y_tick_w {
        push_spaces(buf, y_tick_w - w);
    }
    buf.push_str(trimmed);
    buf.push('\n');
}

/**
 * Allocate `target_width` character columns proportionally across `values` using
 * largest-remainder rounding so the sum is exact and positive slices remain visible
 * whenever space permits.
 */
fn allocate_proportional_widths(values: &[f64], target_width: usize) -> Vec<usize> {
    let n = values.len();
    let mut widths = vec![0usize; n];
    if n == 0 || target_width == 0 {
        return widths;
    }
    let total: f64 = values
        .iter()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .sum();
    if !total.is_finite() || total <= 0.0 {
        return widths;
    }

    let mut fracs: Vec<(usize, f64)> = Vec::with_capacity(n);
    let mut used = 0usize;
    for (idx, &v) in values.iter().enumerate() {
        let clamped = if v.is_finite() && v > 0.0 { v } else { 0.0 };
        let exact = (clamped / total) * target_width as f64;
        let base = exact.floor().max(0.0) as usize;
        widths[idx] = base;
        used += base;
        fracs.push((idx, exact - base as f64));
    }

    let rem = target_width.saturating_sub(used);
    fracs.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for &(idx, _) in fracs.iter().take(rem) {
        widths[idx] += 1;
    }

    // Ensure tiny positive segments get at least 1 character by borrowing from the
    // widest segment when total width can accommodate them.
    for (idx, &v) in values.iter().enumerate() {
        if v.is_finite()
            && v > 0.0
            && widths[idx] == 0
            && let Some((donor, _)) = widths
                .iter()
                .enumerate()
                .filter(|&(_, &w)| w >= 2)
                .max_by_key(|&(_, &w)| w)
        {
            widths[donor] -= 1;
            widths[idx] = 1;
        }
    }

    widths
}

/** Write one row of a colored character grid, trimming trailing spaces cleanly. */
fn write_colored_char_row(
    buf: &mut String,
    row_chars: &[char],
    row_colors: &[Option<(u8, u8, u8)>],
    color: bool,
) {
    let Some(last) = row_chars.iter().rposition(|&c| c != ' ') else {
        return;
    };
    let mut active_color: Option<(u8, u8, u8)> = None;
    for c in 0..=last {
        let ch = row_chars[c];
        if ch == ' ' {
            if active_color.take().is_some() {
                push_reset(buf);
            }
            buf.push(' ');
        } else {
            if color {
                let rgb = row_colors[c];
                if rgb != active_color {
                    if let Some(col_rgb) = rgb {
                        push_fg(buf, col_rgb);
                    } else if active_color.is_some() {
                        push_reset(buf);
                    }
                    active_color = rgb;
                }
            }
            buf.push(ch);
        }
    }
    if active_color.is_some() {
        push_reset(buf);
    }
}

/* -------------------------------------------------------------------------- */
/* Axis layout and exact character-interval tick snapping                     */
/* -------------------------------------------------------------------------- */

struct VerticalLayout {
    axis: AxisTicks,
    plot_h: usize,
    /** Row-indexed labels (`0` = top, `plot_h - 1` = bottom). */
    row_labels: Vec<Option<String>>,
    label_width: usize,
}

struct HorizontalLayout {
    min: f64,
    max: f64,
    plot_w: usize,
    /** Selected `(col_in_plot, label)` tick pairs. */
    ticks: Vec<(usize, String)>,
}

fn ticks_are_evenly_spaced(axis: &AxisTicks) -> bool {
    if axis.ticks.len() < 2 {
        return false;
    }
    let span = axis.max - axis.min;
    if !span.is_finite() || span <= 0.0 {
        return false;
    }
    let eps = span * 1e-6;
    if (axis.ticks[0].pos - axis.min).abs() > eps
        || (axis.ticks[axis.ticks.len() - 1].pos - axis.max).abs() > eps
    {
        return false;
    }
    let expected = span / (axis.ticks.len() - 1) as f64;
    axis.ticks
        .windows(2)
        .all(|w| ((w[1].pos - w[0].pos) - expected).abs() <= eps)
}

/**
 * Plan a vertical numeric axis with whole-line tick spacing when ticks are evenly
 * spaced (shrinking `plot_h` by at most a few lines to keep intervals exact).
 */
fn plan_vertical_axis(min: f64, max: f64, avail_h: usize, include_zero: bool) -> VerticalLayout {
    let avail_h = avail_h.max(MIN_PLOT_HEIGHT);
    let target = if avail_h <= 4 {
        2
    } else {
        (avail_h / 3).clamp(2, 7)
    };
    let mut axis = numeric_ticks(min, max, target, include_zero);

    if axis.ticks.len() > avail_h {
        axis = numeric_ticks(min, max, 2, include_zero);
    }

    if ticks_are_evenly_spaced(&axis) {
        let mut ticks: Vec<Tick> = axis.ticks.clone();
        let max_intervals = avail_h - 1;
        if ticks.len() - 1 > max_intervals {
            ticks = thin_evenly_spaced_ticks(&ticks, max_intervals);
        }
        let intervals = ticks.len().saturating_sub(1);
        if intervals >= 1 && avail_h > intervals {
            let step_rows = (avail_h - 1) / intervals;
            let plot_h = (step_rows * intervals + 1).max(MIN_PLOT_HEIGHT);
            let mut row_labels = vec![None; plot_h];
            for (i, tick) in ticks.iter().enumerate() {
                let row = (intervals - i) * step_rows;
                if row < plot_h {
                    row_labels[row] = Some(tick.label.clone());
                }
            }
            let label_width = row_labels
                .iter()
                .flatten()
                .map(|s| display_width(s))
                .max()
                .unwrap_or(1)
                .max(1);
            return VerticalLayout {
                axis,
                plot_h,
                row_labels,
                label_width,
            };
        }
    }

    // Fallback: project ticks linearly onto `0..avail_h`.
    let plot_h = avail_h;
    let mut row_labels = vec![None; plot_h];
    for tick in &axis.ticks {
        let row = project_y_to_row(tick.pos, axis.min, axis.max, plot_h);
        if row_labels[row].is_none() {
            row_labels[row] = Some(tick.label.clone());
        }
    }
    let label_width = row_labels
        .iter()
        .flatten()
        .map(|s| display_width(s))
        .max()
        .unwrap_or(1)
        .max(1);
    VerticalLayout {
        axis,
        plot_h,
        row_labels,
        label_width,
    }
}

/**
 * Thin an evenly spaced tick slice so its interval count is `<= max_intervals` while
 * preserving exact uniform spacing (preferring a divisor of `intervals`).
 */
fn thin_evenly_spaced_ticks(ticks: &[Tick], max_intervals: usize) -> Vec<Tick> {
    if ticks.len() <= 2 || max_intervals == 0 {
        return match (ticks.first(), ticks.last()) {
            (Some(first), Some(last)) if ticks.len() >= 2 => vec![first.clone(), last.clone()],
            _ => ticks.to_vec(),
        };
    }
    let intervals = ticks.len() - 1;
    let min_stride = intervals.div_ceil(max_intervals).max(1);
    for stride in min_stride..=intervals {
        if intervals.is_multiple_of(stride) {
            return (0..=intervals)
                .step_by(stride)
                .map(|i| ticks[i].clone())
                .collect();
        }
    }
    vec![ticks[0].clone(), ticks[intervals].clone()]
}

fn plan_horizontal_axis(
    x_kind: XAxisKind,
    x_min: f64,
    x_max: f64,
    categories: &[String],
    avail_w: usize,
) -> HorizontalLayout {
    let avail_w = avail_w.max(MIN_PLOT_WIDTH);

    match x_kind {
        XAxisKind::Category => {
            let n = categories.len();
            if n <= 1 {
                let plot_w = avail_w;
                let mut ticks = Vec::new();
                if let Some(first) = categories.first() {
                    let clean = truncate_to_width(&sanitize_label(first), plot_w);
                    ticks.push((plot_w / 2, clean));
                }
                return HorizontalLayout {
                    min: 0.0,
                    max: 0.0,
                    plot_w,
                    ticks,
                };
            }
            let intervals = n - 1;
            let exact_step = (avail_w - 1) / intervals;
            let exact_w = exact_step * intervals + 1;
            let (plot_w, positions): (usize, Vec<usize>) = if exact_step >= 1
                && exact_w >= MIN_PLOT_WIDTH
            {
                let pos = (0..n).map(|i| i * exact_step).collect();
                (exact_w, pos)
            } else {
                let pos = (0..n)
                    .map(|i| {
                        ((i as f64 / intervals as f64) * (avail_w - 1) as f64)
                            .round()
                            .clamp(0.0, (avail_w - 1) as f64) as usize
                    })
                    .collect();
                (avail_w, pos)
            };
            let max_lbl_w = (plot_w / 2).max(6);
            let candidates: Vec<(usize, String)> = positions
                .into_iter()
                .zip(categories.iter())
                .map(|(col, cat)| (col, truncate_to_width(&sanitize_label(cat), max_lbl_w)))
                .collect();
            HorizontalLayout {
                min: 0.0,
                max: (n - 1) as f64,
                plot_w,
                ticks: candidates,
            }
        }
        XAxisKind::Numeric => {
            let probe = numeric_ticks(x_min, x_max, 6, false);
            let est_w = probe
                .ticks
                .iter()
                .map(|t| display_width(&t.label))
                .max()
                .unwrap_or(2)
                .max(2);
            let target = (avail_w / (est_w + 3)).clamp(2, 9);
            let axis = numeric_ticks(x_min, x_max, target, false);
            snap_horizontal_axis(&axis, avail_w)
        }
        XAxisKind::Time { date_only } => {
            let probe = time_ticks(x_min, x_max, 5, date_only);
            let est_w = probe
                .ticks
                .iter()
                .map(|t| display_width(&t.label))
                .max()
                .unwrap_or(5)
                .max(4);
            let target = (avail_w / (est_w + 3)).clamp(2, 8);
            let axis = time_ticks(x_min, x_max, target, date_only);
            snap_horizontal_axis(&axis, avail_w)
        }
    }
}

fn snap_horizontal_axis(axis: &AxisTicks, avail_w: usize) -> HorizontalLayout {
    let avail_w = avail_w.max(MIN_PLOT_WIDTH);
    if ticks_are_evenly_spaced(axis) {
        let max_lbl_w = axis
            .ticks
            .iter()
            .map(|t| display_width(&t.label))
            .max()
            .unwrap_or(1)
            .max(1);
        let min_step = (max_lbl_w + 2).min(avail_w.saturating_sub(1).max(1));
        let max_intervals = ((avail_w - 1) / min_step).max(1);
        let ticks = if axis.ticks.len() - 1 > max_intervals {
            thin_evenly_spaced_ticks(&axis.ticks, max_intervals)
        } else {
            axis.ticks.clone()
        };
        let intervals = ticks.len().saturating_sub(1);
        if intervals >= 1 && avail_w > intervals {
            let step_cols = (avail_w - 1) / intervals;
            let plot_w = step_cols * intervals + 1;
            if plot_w >= MIN_PLOT_WIDTH {
                let positioned = ticks
                    .into_iter()
                    .enumerate()
                    .map(|(i, t)| (i * step_cols, t.label))
                    .collect();
                return HorizontalLayout {
                    min: axis.min,
                    max: axis.max,
                    plot_w,
                    ticks: positioned,
                };
            }
        }
    }

    let positioned = axis
        .ticks
        .iter()
        .map(|t| {
            let col = project_x_to_col(t.pos, axis.min, axis.max, avail_w);
            (col, t.label.clone())
        })
        .collect();
    HorizontalLayout {
        min: axis.min,
        max: axis.max,
        plot_w: avail_w,
        ticks: positioned,
    }
}

fn project_x_to_col(x: f64, min: f64, max: f64, width: usize) -> usize {
    if width <= 1 {
        return 0;
    }
    let span = max - min;
    if !span.is_finite() || span <= 0.0 || !x.is_finite() {
        return width / 2;
    }
    let t = ((x - min) / span).clamp(0.0, 1.0);
    (t * (width - 1) as f64)
        .round()
        .clamp(0.0, (width - 1) as f64) as usize
}

fn project_y_to_row(y: f64, min: f64, max: f64, height: usize) -> usize {
    if height <= 1 {
        return 0;
    }
    let span = max - min;
    if !span.is_finite() || span <= 0.0 || !y.is_finite() {
        return height / 2;
    }
    let t = ((y - min) / span).clamp(0.0, 1.0);
    ((1.0 - t) * (height - 1) as f64)
        .round()
        .clamp(0.0, (height - 1) as f64) as usize
}

/**
 * Filter candidate `(plot_col, label)` ticks so their placed labels never overlap
 * and stay within the chart's right edge.
 */
fn place_x_tick_labels(
    plot_x: usize,
    plot_w: usize,
    candidates: &[(usize, String)],
) -> Vec<(usize, usize, String)> {
    let right_limit = plot_x + plot_w;
    let mut placed: Vec<(usize, usize, String)> = Vec::with_capacity(candidates.len());
    let mut next_free_col = 0usize;

    for (col, label) in candidates {
        if *col >= plot_w {
            continue;
        }
        let w = display_width(label);
        if w == 0 {
            continue;
        }
        let center = plot_x + *col;
        let mut start = center.saturating_sub(w / 2);
        if start + w > right_limit {
            start = right_limit.saturating_sub(w);
        }
        if start < next_free_col {
            continue;
        }
        if placed
            .last()
            .is_some_and(|(prev_col, _, _)| *prev_col == *col)
        {
            continue;
        }
        next_free_col = start + w + 1;
        placed.push((*col, start, label.clone()));
    }
    placed
}

/** Write the horizontal axis border line (`└─┬──`), tick labels row, and centered X label. */
fn write_x_axis(
    buf: &mut String,
    axis_col: usize,
    plot_x: usize,
    plot_w: usize,
    candidates: &[(usize, String)],
    x_label: &str,
) {
    let placed = place_x_tick_labels(plot_x, plot_w, candidates);
    let mut tick_marks = vec![false; plot_w];
    for &(col, _, _) in &placed {
        if col < plot_w {
            tick_marks[col] = true;
        }
    }

    push_spaces(buf, axis_col);
    buf.push(CORNER);
    for &is_tick in &tick_marks {
        buf.push(if is_tick { TICK_X } else { AXIS_H });
    }
    buf.push('\n');

    if !placed.is_empty() {
        let mut cursor = 0usize;
        for &(_, start, ref label) in &placed {
            if start > cursor {
                push_spaces(buf, start - cursor);
                cursor = start;
            }
            buf.push_str(label);
            cursor += display_width(label);
        }
        buf.push('\n');
    }

    let clean_x = sanitize_label(x_label);
    let trimmed_x = clean_x.trim();
    if !trimmed_x.is_empty() {
        let w = display_width(trimmed_x);
        let start = plot_x + plot_w.saturating_sub(w) / 2;
        push_spaces(buf, start);
        buf.push_str(trimmed_x);
        buf.push('\n');
    }
}

fn write_y_axis_prefix(buf: &mut String, label: Option<&str>, y_tick_w: usize) {
    if y_tick_w == 0 {
        buf.push(AXIS_V);
        return;
    }
    match label {
        Some(lbl) => {
            let w = display_width(lbl);
            if w < y_tick_w {
                push_spaces(buf, y_tick_w - w);
            }
            buf.push_str(lbl);
            buf.push(' ');
            buf.push(TICK_Y);
        }
        None => {
            push_spaces(buf, y_tick_w + 1);
            buf.push(AXIS_V);
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Braille canvas (2×4 sub-cells) for Line, Area, Scatter, and Step           */
/* -------------------------------------------------------------------------- */

struct BrailleCanvas {
    plot_w: usize,
    plot_h: usize,
    bits: Vec<u8>,
    series: Vec<Option<usize>>,
}

impl BrailleCanvas {
    fn new(plot_w: usize, plot_h: usize) -> Self {
        let cells = plot_w * plot_h;
        Self {
            plot_w,
            plot_h,
            bits: vec![0; cells],
            series: vec![None; cells],
        }
    }

    fn sub_width(&self) -> usize {
        self.plot_w * BRAILLE_SUB_X
    }

    fn sub_height(&self) -> usize {
        self.plot_h * BRAILLE_SUB_Y
    }

    fn set_pixel(&mut self, px: isize, py: isize, series_idx: usize) {
        if px < 0 || py < 0 {
            return;
        }
        let px = px as usize;
        let py = py as usize;
        if px >= self.sub_width() || py >= self.sub_height() {
            return;
        }
        let cx = px / BRAILLE_SUB_X;
        let cy = py / BRAILLE_SUB_Y;
        let idx = cy * self.plot_w + cx;
        let mask = BRAILLE_BITS[py % BRAILLE_SUB_Y][px % BRAILLE_SUB_X];
        self.bits[idx] |= mask;
        self.series[idx] = Some(series_idx);
    }

    fn fill_vertical(&mut self, px: isize, py0: isize, py1: isize, series_idx: usize) {
        let (lo, hi) = if py0 <= py1 { (py0, py1) } else { (py1, py0) };
        for py in lo..=hi {
            self.set_pixel(px, py, series_idx);
        }
    }

    fn draw_segment(&mut self, x0: isize, y0: isize, x1: isize, y1: isize, series_idx: usize) {
        let dx = (x1 - x0).abs();
        let dy = -(y1 - y0).abs();
        let sx: isize = if x0 < x1 { 1 } else { -1 };
        let sy: isize = if y0 < y1 { 1 } else { -1 };
        let mut err = dx + dy;
        let mut x = x0;
        let mut y = y0;
        loop {
            self.set_pixel(x, y, series_idx);
            if x == x1 && y == y1 {
                break;
            }
            let e2 = 2 * err;
            if e2 >= dy {
                if x == x1 {
                    break;
                }
                err += dy;
                x += sx;
            }
            if e2 <= dx {
                if y == y1 {
                    break;
                }
                err += dx;
                y += sy;
            }
        }
    }

    fn write_row(&self, row: usize, color: bool, buf: &mut String) {
        let base = row * self.plot_w;
        let row_bits = &self.bits[base..base + self.plot_w];
        let row_series = &self.series[base..base + self.plot_w];

        let Some(last) = row_bits.iter().rposition(|&b| b != 0) else {
            return;
        };

        let mut active_color: Option<(u8, u8, u8)> = None;
        for cx in 0..=last {
            let b = row_bits[cx];
            if b == 0 {
                if active_color.take().is_some() {
                    push_reset(buf);
                }
                buf.push(BRAILLE_BLANK);
            } else {
                let ch = char::from_u32(0x2800 + u32::from(b)).unwrap_or(BRAILLE_BLANK);
                if color {
                    let rgb = row_series[cx].map(series_rgb);
                    if rgb != active_color {
                        if let Some(c) = rgb {
                            push_fg(buf, c);
                        } else if active_color.is_some() {
                            push_reset(buf);
                        }
                        active_color = rgb;
                    }
                }
                buf.push(ch);
            }
        }
        if active_color.is_some() {
            push_reset(buf);
        }
    }
}

fn project_to_sub_x(x: f64, min: f64, max: f64, sub_w: usize) -> isize {
    if sub_w <= 1 {
        return 0;
    }
    let span = max - min;
    if !span.is_finite() || span <= 0.0 || !x.is_finite() {
        return (sub_w / 2) as isize;
    }
    let t = ((x - min) / span).clamp(0.0, 1.0);
    (t * (sub_w - 1) as f64)
        .round()
        .clamp(0.0, (sub_w - 1) as f64) as isize
}

fn project_to_sub_y(y: f64, min: f64, max: f64, sub_h: usize) -> isize {
    if sub_h <= 1 {
        return 0;
    }
    let span = max - min;
    if !span.is_finite() || span <= 0.0 || !y.is_finite() {
        return (sub_h / 2) as isize;
    }
    let t = ((y - min) / span).clamp(0.0, 1.0);
    ((1.0 - t) * (sub_h - 1) as f64)
        .round()
        .clamp(0.0, (sub_h - 1) as f64) as isize
}

fn render_line_scatter_or_area(
    model: &ChartModel,
    chart: &StandardChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let (Some((x_min, x_max)), Some((y_min, y_max))) = (chart.x_bounds(), chart.y_bounds()) else {
        return;
    };

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();

    let preliminary_legend_lines = if model.show_legend {
        format_legend_lines(&series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(has_y_label)
        + 2 // x-axis line + x-tick labels line
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(y_min, y_max, avail_h, false);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let h_layout = plan_horizontal_axis(chart.x_kind, x_min, x_max, &chart.categories, avail_w);
    let plot_w = h_layout.plot_w;
    let plot_h = v_layout.plot_h;
    let total_w = plot_x + plot_w;

    let mut canvas = BrailleCanvas::new(plot_w, plot_h);
    let sub_w = canvas.sub_width();
    let sub_h = canvas.sub_height();

    match chart.kind {
        StandardKind::Scatter => {
            for (s_idx, series) in chart.series.iter().enumerate() {
                for &(x, y) in &series.points {
                    let px = project_to_sub_x(x, h_layout.min, h_layout.max, sub_w);
                    let py = project_to_sub_y(y, v_layout.axis.min, v_layout.axis.max, sub_h);
                    canvas.set_pixel(px, py, s_idx);
                }
            }
        }
        StandardKind::Line => {
            for (s_idx, series) in chart.series.iter().enumerate() {
                if series.points.len() == 1 {
                    let (x, y) = series.points[0];
                    let px = project_to_sub_x(x, h_layout.min, h_layout.max, sub_w);
                    let py = project_to_sub_y(y, v_layout.axis.min, v_layout.axis.max, sub_h);
                    canvas.set_pixel(px, py, s_idx);
                } else {
                    for pair in series.points.windows(2) {
                        let px0 = project_to_sub_x(pair[0].0, h_layout.min, h_layout.max, sub_w);
                        let py0 = project_to_sub_y(
                            pair[0].1,
                            v_layout.axis.min,
                            v_layout.axis.max,
                            sub_h,
                        );
                        let px1 = project_to_sub_x(pair[1].0, h_layout.min, h_layout.max, sub_w);
                        let py1 = project_to_sub_y(
                            pair[1].1,
                            v_layout.axis.min,
                            v_layout.axis.max,
                            sub_h,
                        );
                        canvas.draw_segment(px0, py0, px1, py1, s_idx);
                    }
                }
            }
        }
        StandardKind::Area => {
            let baseline_y = 0.0_f64.clamp(v_layout.axis.min, v_layout.axis.max);
            let base_py = project_to_sub_y(baseline_y, v_layout.axis.min, v_layout.axis.max, sub_h);

            // Fill every sub-pixel column between the clamped baseline and the curve.
            for (s_idx, series) in chart.series.iter().enumerate() {
                if series.points.len() == 1 {
                    let (x, y) = series.points[0];
                    let px = project_to_sub_x(x, h_layout.min, h_layout.max, sub_w);
                    let py = project_to_sub_y(y, v_layout.axis.min, v_layout.axis.max, sub_h);
                    canvas.fill_vertical(px, py, base_py, s_idx);
                } else {
                    for pair in series.points.windows(2) {
                        let px0 = project_to_sub_x(pair[0].0, h_layout.min, h_layout.max, sub_w);
                        let py0 = project_to_sub_y(
                            pair[0].1,
                            v_layout.axis.min,
                            v_layout.axis.max,
                            sub_h,
                        );
                        let px1 = project_to_sub_x(pair[1].0, h_layout.min, h_layout.max, sub_w);
                        let py1 = project_to_sub_y(
                            pair[1].1,
                            v_layout.axis.min,
                            v_layout.axis.max,
                            sub_h,
                        );
                        if px0 == px1 {
                            canvas.fill_vertical(px0, py0, base_py, s_idx);
                            canvas.fill_vertical(px1, py1, base_py, s_idx);
                        } else {
                            let (start_x, end_x) = if px0 < px1 { (px0, px1) } else { (px1, px0) };
                            let span_x = (px1 - px0) as f64;
                            for px in start_x..=end_x {
                                let t = (px - px0) as f64 / span_x;
                                let py = (py0 as f64 + t * (py1 - py0) as f64).round() as isize;
                                canvas.fill_vertical(px, py, base_py, s_idx);
                            }
                        }
                    }
                }
            }

            // Re-stroke curve outlines so each series border retains its color cleanly.
            for (s_idx, series) in chart.series.iter().enumerate() {
                for pair in series.points.windows(2) {
                    let px0 = project_to_sub_x(pair[0].0, h_layout.min, h_layout.max, sub_w);
                    let py0 =
                        project_to_sub_y(pair[0].1, v_layout.axis.min, v_layout.axis.max, sub_h);
                    let px1 = project_to_sub_x(pair[1].0, h_layout.min, h_layout.max, sub_w);
                    let py1 =
                        project_to_sub_y(pair[1].1, v_layout.axis.min, v_layout.axis.max, sub_h);
                    canvas.draw_segment(px0, py0, px1, py1, s_idx);
                }
            }
        }
        _ => unreachable!("dedicated renderer handles non-Braille standard chart kinds"),
    }

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.y_label, y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        canvas.write_row(row, config.color, buf);
        buf.push('\n');
    }

    write_x_axis(
        buf,
        axis_col,
        plot_x,
        plot_w,
        &h_layout.ticks,
        &chart.x_label,
    );
}

/* -------------------------------------------------------------------------- */
/* Step chart (box-drawing for single series, Braille staircase for multi)    */
/* -------------------------------------------------------------------------- */

const BOX_UP: u8 = 0x01;
const BOX_DOWN: u8 = 0x02;
const BOX_LEFT: u8 = 0x04;
const BOX_RIGHT: u8 = 0x08;
const BOX_H: u8 = BOX_LEFT | BOX_RIGHT;
const BOX_V: u8 = BOX_UP | BOX_DOWN;
const BOX_DR: u8 = BOX_DOWN | BOX_RIGHT;
const BOX_DL: u8 = BOX_DOWN | BOX_LEFT;
const BOX_UR: u8 = BOX_UP | BOX_RIGHT;
const BOX_UL: u8 = BOX_UP | BOX_LEFT;
const BOX_VR: u8 = BOX_UP | BOX_DOWN | BOX_RIGHT;
const BOX_VL: u8 = BOX_UP | BOX_DOWN | BOX_LEFT;
const BOX_HD: u8 = BOX_DOWN | BOX_LEFT | BOX_RIGHT;
const BOX_HU: u8 = BOX_UP | BOX_LEFT | BOX_RIGHT;

fn box_mask_to_char(mask: u8, isolated_point: bool) -> char {
    match mask {
        0 => {
            if isolated_point {
                '•'
            } else {
                ' '
            }
        }
        BOX_LEFT | BOX_RIGHT | BOX_H => '─',
        BOX_UP | BOX_DOWN | BOX_V => '│',
        BOX_DR => '┌',
        BOX_DL => '┐',
        BOX_UR => '└',
        BOX_UL => '┘',
        BOX_VR => '├',
        BOX_VL => '┤',
        BOX_HD => '┬',
        BOX_HU => '┴',
        _ => '┼',
    }
}

fn render_step(model: &ChartModel, chart: &StandardChart, config: RenderConfig, buf: &mut String) {
    let (Some((x_min, x_max)), Some((y_min, y_max))) = (chart.x_bounds(), chart.y_bounds()) else {
        return;
    };

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();

    let preliminary_legend_lines = if model.show_legend {
        format_legend_lines(&series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(has_y_label)
        + 2
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(y_min, y_max, avail_h, false);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let h_layout = plan_horizontal_axis(chart.x_kind, x_min, x_max, &chart.categories, avail_w);
    let plot_w = h_layout.plot_w;
    let plot_h = v_layout.plot_h;
    let total_w = plot_x + plot_w;

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.y_label, y_tick_w);

    if chart.series.len() == 1 {
        let series = &chart.series[0];
        let mut masks = vec![0u8; plot_h * plot_w];
        let mut has_point = vec![false; plot_h * plot_w];

        for &(x, y) in &series.points {
            let c = project_x_to_col(x, h_layout.min, h_layout.max, plot_w);
            let r = project_y_to_row(y, v_layout.axis.min, v_layout.axis.max, plot_h);
            has_point[r * plot_w + c] = true;
        }

        for pair in series.points.windows(2) {
            let c0 = project_x_to_col(pair[0].0, h_layout.min, h_layout.max, plot_w);
            let r0 = project_y_to_row(pair[0].1, v_layout.axis.min, v_layout.axis.max, plot_h);
            let c1 = project_x_to_col(pair[1].0, h_layout.min, h_layout.max, plot_w);
            let r1 = project_y_to_row(pair[1].1, v_layout.axis.min, v_layout.axis.max, plot_h);

            // Horizontal step at r0 from c0 to c1.
            let (ca, cb) = if c0 <= c1 { (c0, c1) } else { (c1, c0) };
            for c in ca..cb {
                masks[r0 * plot_w + c] |= BOX_RIGHT;
                masks[r0 * plot_w + (c + 1)] |= BOX_LEFT;
            }

            // Vertical riser at c1 from r0 to r1.
            let (ra, rb) = if r0 <= r1 { (r0, r1) } else { (r1, r0) };
            for r in ra..rb {
                masks[r * plot_w + c1] |= BOX_DOWN;
                masks[(r + 1) * plot_w + c1] |= BOX_UP;
            }
        }

        let rgb = series_rgb(0);
        for row in 0..plot_h {
            write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
            let base = row * plot_w;
            let row_chars: Vec<char> = (0..plot_w)
                .map(|c| box_mask_to_char(masks[base + c], has_point[base + c]))
                .collect();
            let row_colors: Vec<Option<(u8, u8, u8)>> = row_chars
                .iter()
                .map(|&ch| (ch != ' ').then_some(rgb))
                .collect();
            write_colored_char_row(buf, &row_chars, &row_colors, config.color);
            buf.push('\n');
        }
    } else {
        // Multi-series step lines use Braille so overlapping staircases never erase each other.
        let mut canvas = BrailleCanvas::new(plot_w, plot_h);
        let sub_w = canvas.sub_width();
        let sub_h = canvas.sub_height();

        for (s_idx, series) in chart.series.iter().enumerate() {
            if series.points.len() == 1 {
                let (x, y) = series.points[0];
                let px = project_to_sub_x(x, h_layout.min, h_layout.max, sub_w);
                let py = project_to_sub_y(y, v_layout.axis.min, v_layout.axis.max, sub_h);
                canvas.set_pixel(px, py, s_idx);
            } else {
                for pair in series.points.windows(2) {
                    let px0 = project_to_sub_x(pair[0].0, h_layout.min, h_layout.max, sub_w);
                    let py0 =
                        project_to_sub_y(pair[0].1, v_layout.axis.min, v_layout.axis.max, sub_h);
                    let px1 = project_to_sub_x(pair[1].0, h_layout.min, h_layout.max, sub_w);
                    let py1 =
                        project_to_sub_y(pair[1].1, v_layout.axis.min, v_layout.axis.max, sub_h);
                    canvas.draw_segment(px0, py0, px1, py0, s_idx);
                    canvas.draw_segment(px1, py0, px1, py1, s_idx);
                }
            }
        }

        for row in 0..plot_h {
            write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
            canvas.write_row(row, config.color, buf);
            buf.push('\n');
        }
    }

    write_x_axis(
        buf,
        axis_col,
        plot_x,
        plot_w,
        &h_layout.ticks,
        &chart.x_label,
    );
}

/* -------------------------------------------------------------------------- */
/* Stacked Area chart                                                         */
/* -------------------------------------------------------------------------- */

/** Collapse a series' points into sorted distinct X values (summing duplicate X). */
fn collapse_series_points(points: &[(f64, f64)]) -> Vec<(f64, f64)> {
    let mut sorted: Vec<(f64, f64)> = points
        .iter()
        .copied()
        .filter(|(x, y)| x.is_finite() && y.is_finite())
        .map(|(x, y)| (if x == 0.0 { 0.0 } else { x }, y.max(0.0)))
        .collect();
    sorted.sort_by(|a, b| a.0.total_cmp(&b.0));

    let mut out: Vec<(f64, f64)> = Vec::with_capacity(sorted.len());
    for (x, y) in sorted {
        if let Some(last) = out.last_mut()
            && last.0.to_bits() == x.to_bits()
        {
            last.1 += y;
        } else {
            out.push((x, y));
        }
    }
    out
}

/** Linearly interpolate `y(qx)` on a sorted non-empty `(x, y)` slice, returning 0 outside range. */
fn eval_series_at_x(pts: &[(f64, f64)], qx: f64) -> f64 {
    if pts.is_empty() || !qx.is_finite() {
        return 0.0;
    }
    if qx < pts[0].0 || qx > pts[pts.len() - 1].0 {
        return 0.0;
    }
    match pts.binary_search_by(|p| p.0.total_cmp(&qx)) {
        Ok(idx) => pts[idx].1,
        Err(ins) => {
            if ins == 0 || ins >= pts.len() {
                0.0
            } else {
                let (x0, y0) = pts[ins - 1];
                let (x1, y1) = pts[ins];
                let span = x1 - x0;
                if span <= 0.0 || !span.is_finite() {
                    y0
                } else {
                    let t = ((qx - x0) / span).clamp(0.0, 1.0);
                    (y0 + t * (y1 - y0)).max(0.0)
                }
            }
        }
    }
}

/** Linearly interpolate a precomputed curve `ys` defined on sorted grid `xs`. */
fn eval_grid_curve(xs: &[f64], ys: &[f64], qx: f64) -> f64 {
    if xs.is_empty() || xs.len() != ys.len() || !qx.is_finite() {
        return 0.0;
    }
    if xs.len() == 1 {
        return ys[0];
    }
    if qx < xs[0] || qx > xs[xs.len() - 1] {
        return 0.0;
    }
    match xs.binary_search_by(|probe| probe.total_cmp(&qx)) {
        Ok(idx) => ys[idx],
        Err(ins) => {
            if ins == 0 || ins >= xs.len() {
                0.0
            } else {
                let x0 = xs[ins - 1];
                let x1 = xs[ins];
                let span = x1 - x0;
                if span <= 0.0 || !span.is_finite() {
                    ys[ins - 1]
                } else {
                    let t = ((qx - x0) / span).clamp(0.0, 1.0);
                    (ys[ins - 1] + t * (ys[ins] - ys[ins - 1])).max(0.0)
                }
            }
        }
    }
}

fn render_stacked_area(
    model: &ChartModel,
    chart: &StandardChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let n_series = chart.series.len();
    if n_series == 0 {
        return;
    }

    let collapsed: Vec<Vec<(f64, f64)>> = chart
        .series
        .iter()
        .map(|s| collapse_series_points(&s.points))
        .collect();

    let mut xs: Vec<f64> = collapsed
        .iter()
        .flat_map(|pts| pts.iter().map(|&(x, _)| x))
        .collect();
    xs.sort_by(f64::total_cmp);
    xs.dedup_by(|a, b| a.to_bits() == b.to_bits());
    if xs.is_empty() {
        return;
    }

    let x_min = xs[0];
    let x_max = *xs.last().unwrap_or(&x_min);

    // Cumulative upper boundaries `cum[s_idx][k]` over the sorted union X grid.
    let mut cum = vec![vec![0.0_f64; xs.len()]; n_series];
    for (k, &x) in xs.iter().enumerate() {
        let mut running = 0.0_f64;
        for s_idx in 0..n_series {
            running += eval_series_at_x(&collapsed[s_idx], x);
            cum[s_idx][k] = running;
        }
    }
    let max_y = cum[n_series - 1].iter().copied().fold(0.0_f64, f64::max);

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();
    let preliminary_legend_lines = if model.show_legend {
        format_shaded_legend_lines(&series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(has_y_label)
        + 2
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(0.0, max_y, avail_h, true);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let h_layout = plan_horizontal_axis(chart.x_kind, x_min, x_max, &chart.categories, avail_w);
    let plot_w = h_layout.plot_w;
    let plot_h = v_layout.plot_h;
    let total_w = plot_x + plot_w;

    let y_min = v_layout.axis.min;
    let y_span = (v_layout.axis.max - y_min).max(f64::EPSILON);

    let mut chars = vec![' '; plot_h * plot_w];
    let mut colors = vec![None::<(u8, u8, u8)>; plot_h * plot_w];

    let col_lo = project_x_to_col(x_min, h_layout.min, h_layout.max, plot_w);
    let col_hi = project_x_to_col(x_max, h_layout.min, h_layout.max, plot_w);
    let single_x_col = (xs.len() == 1 || col_lo == col_hi).then_some(col_lo);

    let mut col_cum = vec![0.0_f64; n_series];
    for col in 0..plot_w {
        if let Some(target_col) = single_x_col {
            if col != target_col {
                continue;
            }
            for s_idx in 0..n_series {
                col_cum[s_idx] = cum[s_idx].iter().copied().fold(0.0_f64, f64::max);
            }
        } else {
            let qx = if plot_w <= 1 {
                h_layout.min
            } else {
                h_layout.min + (col as f64 / (plot_w - 1) as f64) * (h_layout.max - h_layout.min)
            };
            for s_idx in 0..n_series {
                col_cum[s_idx] = eval_grid_curve(&xs, &cum[s_idx], qx);
            }
        }

        let top_total = col_cum[n_series - 1];
        if top_total <= 0.0 {
            continue;
        }

        for r in 0..plot_h {
            let row_y_lo = y_min + (plot_h - 1 - r) as f64 / plot_h as f64 * y_span;
            let row_y_hi = y_min + (plot_h - r) as f64 / plot_h as f64 * y_span;
            if top_total <= row_y_lo {
                continue;
            }

            let filled_hi = row_y_hi.min(top_total);
            let mut best_series = None::<usize>;
            let mut best_overlap = 0.0_f64;
            let mut prev = 0.0_f64;
            for (s_idx, &upper) in col_cum.iter().enumerate() {
                let overlap = (upper.min(filled_hi) - prev.max(row_y_lo)).max(0.0);
                if overlap >= best_overlap && upper > prev {
                    best_overlap = overlap;
                    best_series = Some(s_idx);
                }
                prev = upper;
            }

            let Some(s_idx) = best_series else {
                continue;
            };
            let ch = if config.color {
                if row_y_hi <= top_total {
                    '█'
                } else {
                    let frac = ((top_total - row_y_lo) / (row_y_hi - row_y_lo)).clamp(0.0, 1.0);
                    let eighth = (frac * 8.0).round().clamp(1.0, 8.0) as usize;
                    V_BLOCKS[eighth - 1]
                }
            } else {
                stack_shade(s_idx)
            };

            chars[r * plot_w + col] = ch;
            colors[r * plot_w + col] = Some(series_rgb(s_idx));
        }
    }

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_shaded_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.y_label, y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        let base = row * plot_w;
        write_colored_char_row(
            buf,
            &chars[base..base + plot_w],
            &colors[base..base + plot_w],
            config.color,
        );
        buf.push('\n');
    }

    write_x_axis(
        buf,
        axis_col,
        plot_x,
        plot_w,
        &h_layout.ticks,
        &chart.x_label,
    );
}

/* -------------------------------------------------------------------------- */
/* Horizontal Bar chart (categorical X)                                       */
/* -------------------------------------------------------------------------- */

fn render_horizontal_bars(
    model: &ChartModel,
    chart: &StandardChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let n_cats = chart.categories.len();
    let n_series = chart.series.len();
    if n_cats == 0 || n_series == 0 {
        return;
    }

    let mut grid = vec![vec![None::<f64>; n_series]; n_cats];
    let mut min_val = f64::INFINITY;
    let mut max_val = f64::NEG_INFINITY;
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(x, y) in &series.points {
            if !x.is_finite() || !y.is_finite() {
                continue;
            }
            let c_idx = x.round() as isize;
            if c_idx >= 0 && (c_idx as usize) < n_cats {
                grid[c_idx as usize][s_idx] = Some(y);
                if y < min_val {
                    min_val = y;
                }
                if y > max_val {
                    max_val = y;
                }
            }
        }
    }
    if !min_val.is_finite() || !max_val.is_finite() {
        return;
    }

    let has_neg = min_val < 0.0;
    let dom_min = min_val.min(0.0);
    let dom_max = max_val.max(0.0);
    let effective_max = if dom_min == 0.0 && dom_max == 0.0 {
        1.0
    } else {
        dom_max
    };

    let clean_cats: Vec<String> = chart.categories.iter().map(|c| sanitize_label(c)).collect();
    let raw_cat_w = clean_cats
        .iter()
        .map(|c| display_width(c))
        .max()
        .unwrap_or(1)
        .max(1);

    let mut max_pos_lbl_w = 1usize;
    let mut max_neg_lbl_w = 0usize;
    for &v in grid.iter().flatten().flatten() {
        let w = display_width(&format_value(v));
        if v < 0.0 {
            max_neg_lbl_w = max_neg_lbl_w.max(w);
        } else {
            max_pos_lbl_w = max_pos_lbl_w.max(w);
        }
    }

    let value_overhead = if has_neg {
        max_neg_lbl_w + 1 + max_pos_lbl_w + 1 + 1 // neg lbl + sp + zero axis + sp + pos lbl
    } else {
        max_pos_lbl_w + 1 + 1 // axis + sp + pos lbl
    };
    let cat_cap = config
        .cols
        .saturating_sub(value_overhead + MIN_PLOT_WIDTH + 2)
        .max(8)
        .min((config.cols / 2).max(8));
    let cat_w = raw_cat_w.min(cat_cap);
    let display_cats: Vec<String> = clean_cats
        .iter()
        .map(|c| truncate_to_width(c, cat_w))
        .collect();

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();

    if !has_neg {
        let bar_w = config
            .cols
            .saturating_sub(cat_w + 2 + 1 + max_pos_lbl_w)
            .max(MIN_PLOT_WIDTH);
        let plot_x = cat_w + 2;
        let total_w = plot_x + bar_w + 1 + max_pos_lbl_w;

        write_heading(buf, &model.heading, total_w);
        if model.show_legend {
            for line in format_legend_lines(&series_names, total_w, plot_x, config) {
                buf.push_str(&line);
                buf.push('\n');
            }
        }
        write_y_label(buf, &chart.x_label, cat_w);

        let label_series_row = (n_series - 1) / 2;
        for (c_idx, cat_label) in display_cats.iter().enumerate() {
            if n_series > 1 && c_idx > 0 {
                push_spaces(buf, cat_w + 1);
                buf.push(AXIS_V);
                buf.push('\n');
            }
            for (s_idx, &cell) in grid[c_idx].iter().enumerate() {
                if s_idx == label_series_row {
                    let w = display_width(cat_label);
                    if w < cat_w {
                        push_spaces(buf, cat_w - w);
                    }
                    buf.push_str(cat_label);
                } else {
                    push_spaces(buf, cat_w);
                }
                buf.push(' ');
                buf.push(AXIS_V);

                if let Some(v) = cell {
                    let frac = (v / effective_max).clamp(0.0, 1.0);
                    write_positive_hbar(buf, frac, v > 0.0, bar_w, s_idx, config);
                    buf.push(' ');
                    buf.push_str(&format_value(v));
                }
                buf.push('\n');
            }
        }

        let clean_val_label = sanitize_label(&chart.y_label);
        let trimmed_val = clean_val_label.trim();
        if !trimmed_val.is_empty() {
            let w = display_width(trimmed_val);
            let start = plot_x + bar_w.saturating_sub(w) / 2;
            push_spaces(buf, start);
            buf.push_str(trimmed_val);
            buf.push('\n');
        }
        return;
    }

    // Signed horizontal bars with an explicit zero axis (`│`).
    let neg_lbl_col_w = max_neg_lbl_w + 1;
    let pos_lbl_col_w = if dom_max > 0.0 || grid.iter().flatten().any(|v| *v == Some(0.0)) {
        max_pos_lbl_w + 1
    } else {
        0
    };
    let avail_bar_w = config
        .cols
        .saturating_sub(cat_w + 2 + neg_lbl_col_w + 1 + pos_lbl_col_w)
        .max(MIN_PLOT_WIDTH);
    let span = (dom_max - dom_min).max(f64::EPSILON);
    let (neg_w, pos_w) = if dom_max <= 0.0 {
        (avail_bar_w, 0)
    } else {
        let nw = ((avail_bar_w as f64) * (-dom_min / span))
            .round()
            .clamp(1.0, (avail_bar_w.saturating_sub(1)).max(1) as f64) as usize;
        let pw = avail_bar_w.saturating_sub(nw).max(1);
        (nw, pw)
    };

    let left_zone_w = neg_lbl_col_w + neg_w;
    let zero_col = cat_w + 2 + left_zone_w;
    let total_w = zero_col + 1 + pos_w + pos_lbl_col_w;

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_legend_lines(&series_names, total_w, cat_w + 2, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.x_label, cat_w);

    let label_series_row = (n_series - 1) / 2;
    for (c_idx, cat_label) in display_cats.iter().enumerate() {
        if n_series > 1 && c_idx > 0 {
            push_spaces(buf, zero_col);
            buf.push(AXIS_V);
            buf.push('\n');
        }
        for (s_idx, &cell) in grid[c_idx].iter().enumerate() {
            if s_idx == label_series_row {
                let w = display_width(cat_label);
                if w < cat_w {
                    push_spaces(buf, cat_w - w);
                }
                buf.push_str(cat_label);
            } else {
                push_spaces(buf, cat_w);
            }
            buf.push_str("  ");

            match cell {
                None => {
                    push_spaces(buf, left_zone_w);
                    buf.push(AXIS_V);
                }
                Some(v) if v < 0.0 => {
                    let lbl = format_value(v);
                    let lbl_w = display_width(&lbl);
                    let frac = (-v / (-dom_min).max(f64::EPSILON)).clamp(0.0, 1.0);
                    let bar_chars = negative_hbar_width(frac, neg_w);
                    let used = lbl_w + 1 + bar_chars;
                    push_spaces(buf, left_zone_w.saturating_sub(used));
                    buf.push_str(&lbl);
                    buf.push(' ');
                    write_negative_hbar(buf, frac, neg_w, s_idx, config);
                    buf.push(AXIS_V);
                }
                Some(v) => {
                    push_spaces(buf, left_zone_w);
                    buf.push(AXIS_V);
                    if v > 0.0 && pos_w > 0 {
                        let frac = (v / dom_max.max(f64::EPSILON)).clamp(0.0, 1.0);
                        write_positive_hbar(buf, frac, true, pos_w, s_idx, config);
                    }
                    buf.push(' ');
                    buf.push_str(&format_value(v));
                }
            }
            buf.push('\n');
        }
    }

    let clean_val_label = sanitize_label(&chart.y_label);
    let trimmed_val = clean_val_label.trim();
    if !trimmed_val.is_empty() {
        let w = display_width(trimmed_val);
        let plot_start = cat_w + 2;
        let plot_span = left_zone_w + 1 + pos_w;
        let start = plot_start + plot_span.saturating_sub(w) / 2;
        push_spaces(buf, start);
        buf.push_str(trimmed_val);
        buf.push('\n');
    }
}

fn write_positive_hbar(
    buf: &mut String,
    frac: f64,
    non_zero: bool,
    max_w: usize,
    series_idx: usize,
    config: RenderConfig,
) {
    if max_w == 0 || !non_zero {
        return;
    }
    if config.color {
        push_fg(buf, series_rgb(series_idx));
    }
    let mut eighths = (frac * (max_w * 8) as f64).round() as usize;
    if eighths == 0 {
        eighths = 1;
    }
    eighths = eighths.min(max_w * 8);
    let full = eighths / 8;
    let rem = eighths % 8;
    buf.extend(repeat_n('█', full));
    if rem > 0 {
        buf.push(H_BLOCKS[rem - 1]);
    }
    if config.color {
        push_reset(buf);
    }
}

fn negative_hbar_parts(frac: f64, max_w: usize) -> (Option<char>, usize) {
    if max_w == 0 {
        return (None, 0);
    }
    let mut eighths = (frac * (max_w * 8) as f64).round() as usize;
    if eighths == 0 {
        eighths = 1;
    }
    eighths = eighths.min(max_w * 8);
    let full = eighths / 8;
    let rem = eighths % 8;
    match rem {
        0 => (None, full),
        1..=2 => (Some('▕'), full),
        3..=5 => (Some('▐'), full),
        _ => (None, (full + 1).min(max_w)),
    }
}

fn negative_hbar_width(frac: f64, max_w: usize) -> usize {
    let (partial, full) = negative_hbar_parts(frac, max_w);
    full + usize::from(partial.is_some())
}

fn write_negative_hbar(
    buf: &mut String,
    frac: f64,
    max_w: usize,
    series_idx: usize,
    config: RenderConfig,
) {
    let (partial, full) = negative_hbar_parts(frac, max_w);
    if partial.is_none() && full == 0 {
        return;
    }
    if config.color {
        push_fg(buf, series_rgb(series_idx));
    }
    if let Some(ch) = partial {
        buf.push(ch);
    }
    buf.extend(repeat_n('█', full));
    if config.color {
        push_reset(buf);
    }
}

/* -------------------------------------------------------------------------- */
/* Horizontal Stacked Bar chart (categorical X)                               */
/* -------------------------------------------------------------------------- */

fn render_horizontal_stacked_bars(
    model: &ChartModel,
    chart: &StandardChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let n_cats = chart.categories.len();
    let n_series = chart.series.len();
    if n_cats == 0 || n_series == 0 {
        return;
    }

    let mut grid = vec![vec![0.0_f64; n_series]; n_cats];
    let mut has_any = false;
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(x, y) in &series.points {
            if !x.is_finite() || !y.is_finite() {
                continue;
            }
            let c_idx = x.round() as isize;
            if c_idx >= 0 && (c_idx as usize) < n_cats {
                grid[c_idx as usize][s_idx] += y.max(0.0);
                has_any = true;
            }
        }
    }
    if !has_any {
        return;
    }

    let totals: Vec<f64> = grid.iter().map(|row| row.iter().sum()).collect();
    let max_total = totals.iter().copied().fold(0.0_f64, f64::max);
    let effective_max = if max_total <= 0.0 { 1.0 } else { max_total };
    let total_labels: Vec<String> = totals.iter().map(|&t| format_value(t)).collect();
    let max_total_lbl_w = total_labels
        .iter()
        .map(|s| display_width(s))
        .max()
        .unwrap_or(1)
        .max(1);

    let clean_cats: Vec<String> = chart.categories.iter().map(|c| sanitize_label(c)).collect();
    let raw_cat_w = clean_cats
        .iter()
        .map(|c| display_width(c))
        .max()
        .unwrap_or(1)
        .max(1);
    let cat_cap = config
        .cols
        .saturating_sub(max_total_lbl_w + MIN_PLOT_WIDTH + 4)
        .max(8)
        .min((config.cols / 2).max(8));
    let cat_w = raw_cat_w.min(cat_cap);
    let display_cats: Vec<String> = clean_cats
        .iter()
        .map(|c| truncate_to_width(c, cat_w))
        .collect();

    let bar_w = config
        .cols
        .saturating_sub(cat_w + 2 + 1 + max_total_lbl_w)
        .max(MIN_PLOT_WIDTH);
    let plot_x = cat_w + 2;
    let total_w = plot_x + bar_w + 1 + max_total_lbl_w;
    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_shaded_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.x_label, cat_w);

    for (c_idx, cat_label) in display_cats.iter().enumerate() {
        let w = display_width(cat_label);
        if w < cat_w {
            push_spaces(buf, cat_w - w);
        }
        buf.push_str(cat_label);
        buf.push(' ');
        buf.push(AXIS_V);

        let row_total = totals[c_idx];
        if row_total > 0.0 {
            let target_chars = ((row_total / effective_max) * bar_w as f64)
                .round()
                .clamp(1.0, bar_w as f64) as usize;
            let seg_widths = allocate_proportional_widths(&grid[c_idx], target_chars);
            for (s_idx, &seg_w) in seg_widths.iter().enumerate() {
                if seg_w == 0 {
                    continue;
                }
                if config.color {
                    push_fg(buf, series_rgb(s_idx));
                    buf.extend(repeat_n('█', seg_w));
                    push_reset(buf);
                } else {
                    buf.extend(repeat_n(stack_shade(s_idx), seg_w));
                }
            }
        }

        buf.push(' ');
        buf.push_str(&total_labels[c_idx]);
        buf.push('\n');
    }

    let clean_val_label = sanitize_label(&chart.y_label);
    let trimmed_val = clean_val_label.trim();
    if !trimmed_val.is_empty() {
        let w = display_width(trimmed_val);
        let start = plot_x + bar_w.saturating_sub(w) / 2;
        push_spaces(buf, start);
        buf.push_str(trimmed_val);
        buf.push('\n');
    }
}

/* -------------------------------------------------------------------------- */
/* Vertical Bar chart (numeric or time X)                                     */
/* -------------------------------------------------------------------------- */

fn render_vertical_bars(
    model: &ChartModel,
    chart: &StandardChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let n_series = chart.series.len();
    if n_series == 0 {
        return;
    }
    if chart.x_bounds().is_none() {
        return;
    }
    let Some((y_min, y_max)) = chart.y_bounds() else {
        return;
    };

    // Collect sorted distinct X positions across all series.
    let mut xs: Vec<f64> = Vec::new();
    for series in &chart.series {
        for &(raw_x, _) in &series.points {
            if raw_x.is_finite() {
                xs.push(if raw_x == 0.0 { 0.0 } else { raw_x });
            }
        }
    }
    xs.sort_by(f64::total_cmp);
    xs.dedup_by(|a, b| a.to_bits() == b.to_bits());
    if xs.is_empty() {
        return;
    }

    let n_groups = xs.len();
    let mut grid = vec![vec![None::<f64>; n_series]; n_groups];
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(raw_x, y) in &series.points {
            if !raw_x.is_finite() || !y.is_finite() {
                continue;
            }
            let x = if raw_x == 0.0 { 0.0 } else { raw_x };
            if let Ok(g_idx) = xs.binary_search_by(|probe| probe.total_cmp(&x)) {
                grid[g_idx][s_idx] = Some(y);
            }
        }
    }

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();
    let preliminary_legend_lines = if model.show_legend {
        format_legend_lines(&series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(has_y_label)
        + 2
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(y_min, y_max, avail_h, true);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;
    let plot_h = v_layout.plot_h;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);

    // Choose bar width, group gaps, and per-group starting columns. Every bar is at
    // least 1 character wide; expand plot width when groups * series exceed `avail_w`.
    let gap = if n_groups > 1 { 1 } else { 0 };
    let min_needed = n_groups
        .saturating_mul(n_series)
        .saturating_add(n_groups.saturating_sub(1) * gap);
    let (bar_w, plot_w, group_starts) = if min_needed > avail_w {
        let group_w = n_series;
        let stride = group_w + gap;
        let w = min_needed.max(MIN_PLOT_WIDTH);
        let starts: Vec<usize> = (0..n_groups).map(|g| g * stride).collect();
        (1usize, w, starts)
    } else {
        let per_group_budget =
            (avail_w.saturating_sub(n_groups.saturating_sub(1) * gap)) / n_groups;
        let bw = (per_group_budget / n_series).clamp(1, 5);
        let gw = bw * n_series;
        let gg = if n_groups > 1 {
            let leftover = avail_w.saturating_sub(n_groups * gw);
            (leftover / (n_groups - 1)).clamp(1, 3)
        } else {
            0
        };
        let used_w = n_groups * gw + n_groups.saturating_sub(1) * gg;
        let w = used_w.max(MIN_PLOT_WIDTH);
        let pad_left = w.saturating_sub(used_w) / 2;
        let stride = gw + gg;
        let starts: Vec<usize> = (0..n_groups).map(|g| pad_left + g * stride).collect();
        (bw, w, starts)
    };
    let group_w = bar_w * n_series;
    let total_w = plot_x + plot_w;

    // Build cell grid (`plot_h` rows × `plot_w` cols).
    const SUB_PER_ROW: usize = 8;
    let total_sub = plot_h * SUB_PER_ROW;
    let y_span = (v_layout.axis.max - v_layout.axis.min).max(f64::EPSILON);

    // Snap the zero baseline to a clean row boundary so positive bars start at the
    // bottom of their row (`▁..█`) and negative bars hang cleanly from the top.
    let raw_zero_sub = ((0.0 - v_layout.axis.min) / y_span).clamp(0.0, 1.0) * total_sub as f64;
    let mut zero_row_units = ((raw_zero_sub / SUB_PER_ROW as f64).round() as usize).min(plot_h);
    if v_layout.axis.min < 0.0 && v_layout.axis.max > 0.0 {
        zero_row_units = zero_row_units.clamp(1, plot_h - 1);
    }
    let zero_sub = zero_row_units * SUB_PER_ROW;

    let mut chars = vec![' '; plot_h * plot_w];
    let mut colors = vec![None::<(u8, u8, u8)>; plot_h * plot_w];

    for (g_idx, &g_start) in group_starts.iter().enumerate() {
        for (s_idx, &cell) in grid[g_idx].iter().enumerate() {
            let Some(val) = cell else {
                continue;
            };
            if val == 0.0 {
                continue;
            }
            let col_start = g_start + s_idx * bar_w;
            let raw_u = (((val - v_layout.axis.min) / y_span).clamp(0.0, 1.0) * total_sub as f64)
                .round() as usize;
            let rgb = series_rgb(s_idx);

            if val > 0.0 {
                let u_top = raw_u.max(zero_sub + 1).min(total_sub);
                for r in 0..plot_h {
                    let row_lo = (plot_h - 1 - r) * SUB_PER_ROW;
                    let row_hi = row_lo + SUB_PER_ROW;
                    let lo = row_lo.max(zero_sub);
                    let hi = row_hi.min(u_top);
                    if hi > lo {
                        let fill = hi - lo;
                        let ch = V_BLOCKS[fill.clamp(1, 8) - 1];
                        for c in col_start..(col_start + bar_w).min(plot_w) {
                            chars[r * plot_w + c] = ch;
                            colors[r * plot_w + c] = Some(rgb);
                        }
                    }
                }
            } else {
                let u_bot = raw_u.min(zero_sub.saturating_sub(1));
                for r in 0..plot_h {
                    let row_lo = (plot_h - 1 - r) * SUB_PER_ROW;
                    let row_hi = row_lo + SUB_PER_ROW;
                    let lo = row_lo.max(u_bot);
                    let hi = row_hi.min(zero_sub);
                    if hi > lo {
                        let fill = hi - lo;
                        let ch = if fill >= 6 {
                            '█'
                        } else if fill >= 3 {
                            '▀'
                        } else {
                            '▔'
                        };
                        for c in col_start..(col_start + bar_w).min(plot_w) {
                            chars[r * plot_w + c] = ch;
                            colors[r * plot_w + c] = Some(rgb);
                        }
                    }
                }
            }
        }
    }

    // Build X ticks anchored to bar group centers.
    let x_ticks: Vec<(usize, String)> = xs
        .iter()
        .enumerate()
        .map(|(g_idx, &x)| {
            let center = (group_starts[g_idx] + group_w / 2).min(plot_w - 1);
            let label = match chart.x_kind {
                XAxisKind::Time { date_only } => format_bar_time_label(x, &xs, date_only),
                _ => format_value(x),
            };
            (center, label)
        })
        .collect();

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.y_label, y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        let row_start = row * plot_w;
        write_colored_char_row(
            buf,
            &chars[row_start..row_start + plot_w],
            &colors[row_start..row_start + plot_w],
            config.color,
        );
        buf.push('\n');
    }

    write_x_axis(buf, axis_col, plot_x, plot_w, &x_ticks, &chart.x_label);
}

/* -------------------------------------------------------------------------- */
/* Vertical Stacked Bar chart (numeric or time X)                             */
/* -------------------------------------------------------------------------- */

fn render_vertical_stacked_bars(
    model: &ChartModel,
    chart: &StandardChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let n_series = chart.series.len();
    if n_series == 0 {
        return;
    }

    let mut xs: Vec<f64> = Vec::new();
    for series in &chart.series {
        for &(raw_x, _) in &series.points {
            if raw_x.is_finite() {
                xs.push(if raw_x == 0.0 { 0.0 } else { raw_x });
            }
        }
    }
    xs.sort_by(f64::total_cmp);
    xs.dedup_by(|a, b| a.to_bits() == b.to_bits());
    if xs.is_empty() {
        return;
    }

    let n_groups = xs.len();
    let mut grid = vec![vec![0.0_f64; n_series]; n_groups];
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(raw_x, y) in &series.points {
            if !raw_x.is_finite() || !y.is_finite() {
                continue;
            }
            let x = if raw_x == 0.0 { 0.0 } else { raw_x };
            if let Ok(g_idx) = xs.binary_search_by(|probe| probe.total_cmp(&x)) {
                grid[g_idx][s_idx] += y.max(0.0);
            }
        }
    }

    let max_stacked = grid
        .iter()
        .map(|row| row.iter().sum::<f64>())
        .fold(0.0_f64, f64::max);

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();
    let preliminary_legend_lines = if model.show_legend {
        format_shaded_legend_lines(&series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(has_y_label)
        + 2
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(0.0, max_stacked, avail_h, true);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;
    let plot_h = v_layout.plot_h;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let gap = if n_groups > 1 { 1 } else { 0 };
    let min_needed = n_groups.saturating_add(n_groups.saturating_sub(1) * gap);
    let (bar_w, plot_w, group_starts) = if min_needed > avail_w {
        let stride = 1 + gap;
        let w = min_needed.max(MIN_PLOT_WIDTH);
        let starts: Vec<usize> = (0..n_groups).map(|g| g * stride).collect();
        (1usize, w, starts)
    } else {
        let bw = (avail_w.saturating_sub(n_groups.saturating_sub(1) * gap) / n_groups).clamp(1, 6);
        let gg = if n_groups > 1 {
            let leftover = avail_w.saturating_sub(n_groups * bw);
            (leftover / (n_groups - 1)).clamp(1, 3)
        } else {
            0
        };
        let used_w = n_groups * bw + n_groups.saturating_sub(1) * gg;
        let w = used_w.max(MIN_PLOT_WIDTH);
        let pad_left = w.saturating_sub(used_w) / 2;
        let stride = bw + gg;
        let starts: Vec<usize> = (0..n_groups).map(|g| pad_left + g * stride).collect();
        (bw, w, starts)
    };
    let total_w = plot_x + plot_w;

    let mut chars = vec![' '; plot_h * plot_w];
    let mut colors = vec![None::<(u8, u8, u8)>; plot_h * plot_w];
    let y_min = v_layout.axis.min;
    let y_span = (v_layout.axis.max - y_min).max(f64::EPSILON);

    for (g_idx, &g_start) in group_starts.iter().enumerate() {
        fill_vertical_stacked_column(
            &grid[g_idx],
            g_start,
            bar_w,
            plot_w,
            plot_h,
            y_min,
            y_span,
            config.color,
            &mut chars,
            &mut colors,
        );
    }

    let x_ticks: Vec<(usize, String)> = xs
        .iter()
        .enumerate()
        .map(|(g_idx, &x)| {
            let center = (group_starts[g_idx] + bar_w / 2).min(plot_w - 1);
            let label = match chart.x_kind {
                XAxisKind::Time { date_only } => format_bar_time_label(x, &xs, date_only),
                _ => format_value(x),
            };
            (center, label)
        })
        .collect();

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_shaded_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, &chart.y_label, y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        let base = row * plot_w;
        write_colored_char_row(
            buf,
            &chars[base..base + plot_w],
            &colors[base..base + plot_w],
            config.color,
        );
        buf.push('\n');
    }

    write_x_axis(buf, axis_col, plot_x, plot_w, &x_ticks, &chart.x_label);
}

/** Paint one vertical stacked bar column spanning `col_start..col_start + bar_w`. */
#[allow(clippy::too_many_arguments)]
fn fill_vertical_stacked_column(
    values: &[f64],
    col_start: usize,
    bar_w: usize,
    plot_w: usize,
    plot_h: usize,
    y_min: f64,
    y_span: f64,
    color: bool,
    chars: &mut [char],
    colors: &mut [Option<(u8, u8, u8)>],
) {
    let total: f64 = values.iter().sum();
    if total <= 0.0 {
        return;
    }
    let single_series = values.len() == 1;
    let col_end = (col_start + bar_w).min(plot_w);

    for r in 0..plot_h {
        let row_y_lo = y_min + (plot_h - 1 - r) as f64 / plot_h as f64 * y_span;
        let row_y_hi = y_min + (plot_h - r) as f64 / plot_h as f64 * y_span;
        if total <= row_y_lo {
            continue;
        }

        let filled_hi = row_y_hi.min(total);
        let mut best_series = None::<usize>;
        let mut best_overlap = 0.0_f64;
        let mut prev = 0.0_f64;
        for (s_idx, &val) in values.iter().enumerate() {
            let upper = prev + val;
            let overlap = (upper.min(filled_hi) - prev.max(row_y_lo)).max(0.0);
            if overlap >= best_overlap && val > 0.0 {
                best_overlap = overlap;
                best_series = Some(s_idx);
            }
            prev = upper;
        }

        let Some(s_idx) = best_series else {
            continue;
        };
        let ch = if color || single_series {
            if row_y_hi <= total {
                '█'
            } else {
                let frac = ((total - row_y_lo) / (row_y_hi - row_y_lo)).clamp(0.0, 1.0);
                let eighth = (frac * 8.0).round().clamp(1.0, 8.0) as usize;
                V_BLOCKS[eighth - 1]
            }
        } else {
            stack_shade(s_idx)
        };

        let rgb = series_rgb(s_idx);
        for c in col_start..col_end {
            chars[r * plot_w + c] = ch;
            colors[r * plot_w + c] = Some(rgb);
        }
    }
}

fn format_bar_time_label(x: f64, xs: &[f64], date_only: bool) -> String {
    let full = format_time_value(x, date_only);
    if date_only {
        return full;
    }
    // Strip redundant date prefix if all timestamps share the same YYYY-MM-DD prefix.
    if let (Some(&first), Some(&last)) = (xs.first(), xs.last()) {
        let f_date = format_time_value(first, true);
        let l_date = format_time_value(last, true);
        if f_date == l_date
            && let Some((_, time_part)) = full.split_once(' ')
        {
            return time_part
                .strip_suffix(":00")
                .unwrap_or(time_part)
                .to_owned();
        }
    }
    full
}

/* -------------------------------------------------------------------------- */
/* Histogram chart                                                            */
/* -------------------------------------------------------------------------- */

fn render_histogram(
    model: &ChartModel,
    chart: &HistogramChart,
    config: RenderConfig,
    buf: &mut String,
) {
    let n_bins = chart.bins.len();
    let n_series = chart.series_names.len();
    if n_bins == 0 || n_series == 0 {
        return;
    }

    let max_count = chart.max_bin_total() as f64;
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();
    let show_legend = model.show_legend || n_series > 1;
    let preliminary_legend_lines = if show_legend {
        format_shaded_legend_lines(&chart.series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + 1 // y label ("count")
        + 2 // x-axis + x ticks
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(0.0, max_count.max(1.0), avail_h, true);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;
    let plot_h = v_layout.plot_h;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let bin_w = (avail_w / n_bins).clamp(1, 12);
    let used_w = n_bins * bin_w;
    let plot_w = used_w.max(MIN_PLOT_WIDTH);
    let total_w = plot_x + plot_w;

    let mut chars = vec![' '; plot_h * plot_w];
    let mut colors = vec![None::<(u8, u8, u8)>; plot_h * plot_w];
    let y_min = v_layout.axis.min;
    let y_span = (v_layout.axis.max - y_min).max(f64::EPSILON);

    for (b_idx, bin) in chart.bins.iter().enumerate() {
        let vals: Vec<f64> = bin.counts.iter().map(|&c| c as f64).collect();
        fill_vertical_stacked_column(
            &vals,
            b_idx * bin_w,
            bin_w,
            plot_w,
            plot_h,
            y_min,
            y_span,
            config.color,
            &mut chars,
            &mut colors,
        );
    }

    // Place X ticks along bin boundaries (`start` for each bin plus final `end`).
    let mut x_ticks: Vec<(usize, String)> = Vec::with_capacity(n_bins + 1);
    for (b_idx, bin) in chart.bins.iter().enumerate() {
        let col = (b_idx * bin_w).min(plot_w - 1);
        x_ticks.push((col, format_value(bin.start)));
    }
    if let Some(last) = chart.bins.last() {
        let end_col = used_w.saturating_sub(1).min(plot_w - 1);
        x_ticks.push((end_col, format_value(last.end)));
    }

    write_heading(buf, &model.heading, total_w);
    if show_legend {
        for line in format_shaded_legend_lines(&chart.series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    write_y_label(buf, "count", y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        let base = row * plot_w;
        write_colored_char_row(
            buf,
            &chars[base..base + plot_w],
            &colors[base..base + plot_w],
            config.color,
        );
        buf.push('\n');
    }

    write_x_axis(buf, axis_col, plot_x, plot_w, &x_ticks, &chart.x_label);
}

/* -------------------------------------------------------------------------- */
/* Boxplot chart (horizontal box-and-whisker)                                 */
/* -------------------------------------------------------------------------- */

fn render_boxplot(
    model: &ChartModel,
    chart: &BoxplotChart,
    config: RenderConfig,
    buf: &mut String,
) {
    if chart.boxes.is_empty() {
        return;
    }
    let Some((v_min, v_max)) = chart.value_bounds() else {
        return;
    };

    let clean_names: Vec<String> = chart
        .boxes
        .iter()
        .map(|b| sanitize_label(&b.name))
        .collect();
    let raw_cat_w = clean_names
        .iter()
        .map(|s| display_width(s))
        .max()
        .unwrap_or(1)
        .max(1);
    let cat_cap = config
        .cols
        .saturating_sub(MIN_PLOT_WIDTH + 2)
        .max(8)
        .min((config.cols / 2).max(8));
    let cat_w = raw_cat_w.min(cat_cap);
    let display_names: Vec<String> = clean_names
        .iter()
        .map(|s| truncate_to_width(s, cat_w))
        .collect();

    let axis_col = cat_w + 1;
    let plot_x = cat_w + 2;
    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let h_layout = plan_horizontal_axis(XAxisKind::Numeric, v_min, v_max, &[], avail_w);
    let plot_w = h_layout.plot_w;
    let total_w = plot_x + plot_w;

    write_heading(buf, &model.heading, total_w);
    write_y_label(buf, &chart.group_label, cat_w);

    for (idx, (box_item, label)) in chart.boxes.iter().zip(display_names.iter()).enumerate() {
        let w = display_width(label);
        if w < cat_w {
            push_spaces(buf, cat_w - w);
        }
        buf.push_str(label);
        buf.push(' ');
        buf.push(AXIS_V);

        let c_min = project_x_to_col(box_item.min, h_layout.min, h_layout.max, plot_w);
        let c_q1 = project_x_to_col(box_item.q1, h_layout.min, h_layout.max, plot_w).max(c_min);
        let c_q3 = project_x_to_col(box_item.q3, h_layout.min, h_layout.max, plot_w).max(c_q1);
        let c_med =
            project_x_to_col(box_item.median, h_layout.min, h_layout.max, plot_w).clamp(c_q1, c_q3);
        let c_max = project_x_to_col(box_item.max, h_layout.min, h_layout.max, plot_w).max(c_q3);

        let mut row_chars = vec![' '; plot_w];
        let mut row_colors = vec![None::<(u8, u8, u8)>; plot_w];
        let rgb = series_rgb(idx);

        // Left whisker (`├────`) from min to q1.
        if c_min < c_q1 {
            row_chars[c_min] = '├';
            row_colors[c_min] = Some(rgb);
            for c in (c_min + 1)..c_q1 {
                row_chars[c] = '─';
                row_colors[c] = Some(rgb);
            }
        }

        // Right whisker (`────┤`) from q3 to max.
        if c_q3 < c_max {
            for c in (c_q3 + 1)..c_max {
                row_chars[c] = '─';
                row_colors[c] = Some(rgb);
            }
            row_chars[c_max] = '┤';
            row_colors[c_max] = Some(rgb);
        }

        // IQR box (`████`) from q1 to q3.
        for c in c_q1..=c_q3 {
            row_chars[c] = '█';
            row_colors[c] = Some(rgb);
        }

        // Median marker (`┃`) in default foreground so it contrasts cleanly on any theme.
        row_chars[c_med] = '┃';
        row_colors[c_med] = None;

        write_colored_char_row(buf, &row_chars, &row_colors, config.color);
        buf.push('\n');
    }

    write_x_axis(
        buf,
        axis_col,
        plot_x,
        plot_w,
        &h_layout.ticks,
        &chart.value_label,
    );
}

/* -------------------------------------------------------------------------- */
/* Candlestick chart (OHLC vertical candles)                                  */
/* -------------------------------------------------------------------------- */

/** Aggregate `candles` into `target` OHLC buckets when candle count exceeds plot width. */
fn aggregate_candles(candles: &[Candle], target: usize) -> Vec<Candle> {
    let n = candles.len();
    if target == 0 || n <= target {
        return candles.to_vec();
    }
    let mut out = Vec::with_capacity(target);
    for b in 0..target {
        let start = b * n / target;
        let end = ((b + 1) * n / target).max(start + 1).min(n);
        let slice = &candles[start..end];
        let open = slice[0].open;
        let close = slice[slice.len() - 1].close;
        let mut high = slice[0].high;
        let mut low = slice[0].low;
        for c in slice {
            if c.high > high {
                high = c.high;
            }
            if c.low < low {
                low = c.low;
            }
        }
        out.push(Candle {
            x: slice[0].x,
            open,
            high,
            low,
            close,
        });
    }
    out
}

fn render_candlestick(
    model: &ChartModel,
    chart: &CandlestickChart,
    config: RenderConfig,
    buf: &mut String,
) {
    if chart.candles.is_empty() {
        return;
    }
    let Some((y_min, y_max)) = chart.y_bounds() else {
        return;
    };

    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();
    let overhead =
        usize::from(has_heading) + usize::from(has_y_label) + 2 + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(y_min, y_max, avail_h, false);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;
    let plot_h = v_layout.plot_h;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let displayed = aggregate_candles(&chart.candles, avail_w);
    let n = displayed.len();

    let (plot_w, cols): (usize, Vec<usize>) = if n == 1 {
        let w = avail_w.clamp(MIN_PLOT_WIDTH, 16);
        (w, vec![w / 2])
    } else if n >= avail_w {
        (n, (0..n).collect())
    } else {
        let stride = (avail_w / n).clamp(1, 4);
        let used_w = (n - 1) * stride + 1;
        let w = used_w.max(MIN_PLOT_WIDTH);
        let pad_left = w.saturating_sub(used_w) / 2;
        (w, (0..n).map(|i| pad_left + i * stride).collect())
    };
    let total_w = plot_x + plot_w;

    let mut chars = vec![' '; plot_h * plot_w];
    let mut colors = vec![None::<(u8, u8, u8)>; plot_h * plot_w];

    for (&col, candle) in cols.iter().zip(displayed.iter()) {
        if col >= plot_w {
            continue;
        }
        let scale = candle.open.abs().max(candle.close.abs()).max(1.0);
        let is_doji = (candle.close - candle.open).abs() <= f64::EPSILON * scale * 16.0;
        let is_bull = candle.close >= candle.open;
        let rgb = if is_doji {
            DOJI_RGB
        } else if is_bull {
            BULL_RGB
        } else {
            BEAR_RGB
        };

        let r_high = project_y_to_row(candle.high, v_layout.axis.min, v_layout.axis.max, plot_h);
        let r_low =
            project_y_to_row(candle.low, v_layout.axis.min, v_layout.axis.max, plot_h).max(r_high);
        let body_hi = candle.open.max(candle.close);
        let body_lo = candle.open.min(candle.close);
        let r_body_top = project_y_to_row(body_hi, v_layout.axis.min, v_layout.axis.max, plot_h)
            .clamp(r_high, r_low);
        let r_body_bot = project_y_to_row(body_lo, v_layout.axis.min, v_layout.axis.max, plot_h)
            .clamp(r_body_top, r_low);

        // Draw high-to-low wick first.
        for r in r_high..=r_low {
            chars[r * plot_w + col] = '│';
            colors[r * plot_w + col] = Some(rgb);
        }

        // Overlay candle body (`█` bull, `▓` bear, `─` doji).
        if is_doji {
            chars[r_body_top * plot_w + col] = '─';
            colors[r_body_top * plot_w + col] = Some(rgb);
        } else {
            let body_ch = if is_bull { '█' } else { '▓' };
            for r in r_body_top..=r_body_bot {
                chars[r * plot_w + col] = body_ch;
                colors[r * plot_w + col] = Some(rgb);
            }
        }
    }

    let all_xs: Vec<f64> = displayed.iter().map(|c| c.x).collect();
    let max_cat_w = (plot_w / 2).max(6);
    let x_ticks: Vec<(usize, String)> = cols
        .iter()
        .zip(displayed.iter())
        .map(|(&col, candle)| {
            let label = match chart.x_kind {
                XAxisKind::Category => {
                    let idx = candle.x.round().max(0.0) as usize;
                    chart
                        .categories
                        .get(idx)
                        .map(|s| truncate_to_width(&sanitize_label(s), max_cat_w))
                        .unwrap_or_else(|| format_value(candle.x))
                }
                XAxisKind::Time { date_only } => {
                    format_bar_time_label(candle.x, &all_xs, date_only)
                }
                XAxisKind::Numeric => format_value(candle.x),
            };
            (col, label)
        })
        .collect();

    write_heading(buf, &model.heading, total_w);
    write_y_label(buf, &chart.y_label, y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        let base = row * plot_w;
        write_colored_char_row(
            buf,
            &chars[base..base + plot_w],
            &colors[base..base + plot_w],
            config.color,
        );
        buf.push('\n');
    }

    write_x_axis(buf, axis_col, plot_x, plot_w, &x_ticks, &chart.x_label);
}

/* -------------------------------------------------------------------------- */
/* Bubble chart (4-level Unicode circle glyphs)                               */
/* -------------------------------------------------------------------------- */

fn render_bubble(model: &ChartModel, chart: &BubbleChart, config: RenderConfig, buf: &mut String) {
    let (Some((x_min, x_max)), Some((y_min, y_max)), Some((s_min, s_max))) =
        (chart.x_bounds(), chart.y_bounds(), chart.size_bounds())
    else {
        return;
    };

    let series_names: Vec<String> = chart.series.iter().map(|s| s.name.clone()).collect();
    let clean_size_label = sanitize_label(&chart.size_label);
    let trimmed_size_label = clean_size_label.trim();
    let has_size_note = !trimmed_size_label.is_empty();
    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_y_label = !sanitize_label(&chart.y_label).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();

    let preliminary_legend_lines = if model.show_legend {
        format_legend_lines(&series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(has_size_note)
        + usize::from(has_y_label)
        + 2
        + usize::from(has_x_label);
    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);

    let v_layout = plan_vertical_axis(y_min, y_max, avail_h, false);
    let y_tick_w = v_layout.label_width;
    let axis_col = y_tick_w + 1;
    let plot_x = y_tick_w + 2;

    let avail_w = config.cols.saturating_sub(plot_x).max(MIN_PLOT_WIDTH);
    let h_layout = plan_horizontal_axis(chart.x_kind, x_min, x_max, &[], avail_w);
    let plot_w = h_layout.plot_w;
    let plot_h = v_layout.plot_h;
    let total_w = plot_x + plot_w;

    let s_span = s_max - s_min;
    let const_size = !s_span.is_finite()
        || s_span <= f64::EPSILON * s_max.abs().max(s_min.abs()).max(1.0) * 16.0;

    let mut cells = vec![None::<(usize, usize)>; plot_h * plot_w];
    for (s_idx, series) in chart.series.iter().enumerate() {
        for p in &series.points {
            if !p.x.is_finite() || !p.y.is_finite() || !p.size.is_finite() {
                continue;
            }
            let col = project_x_to_col(p.x, h_layout.min, h_layout.max, plot_w);
            let row = project_y_to_row(p.y, v_layout.axis.min, v_layout.axis.max, plot_h);
            let level = if const_size {
                2
            } else {
                let t = ((p.size - s_min) / s_span).clamp(0.0, 1.0);
                (t * 3.0).round().clamp(0.0, 3.0) as usize
            };
            let idx = row * plot_w + col;
            if cells[idx].is_none_or(|(prev_level, _)| level >= prev_level) {
                cells[idx] = Some((level, s_idx));
            }
        }
    }

    write_heading(buf, &model.heading, total_w);
    if model.show_legend {
        for line in format_legend_lines(&series_names, total_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    if has_size_note {
        let note = format!(
            "{}: {} {}  {}  {}  {} {}",
            trimmed_size_label,
            BUBBLE_GLYPHS[0],
            format_value(s_min),
            BUBBLE_GLYPHS[1],
            BUBBLE_GLYPHS[2],
            BUBBLE_GLYPHS[3],
            format_value(s_max),
        );
        let pad = if plot_x + display_width(&note) <= config.cols.max(total_w) {
            plot_x
        } else {
            0
        };
        push_spaces(buf, pad);
        buf.push_str(&note);
        buf.push('\n');
    }
    write_y_label(buf, &chart.y_label, y_tick_w);

    for row in 0..plot_h {
        write_y_axis_prefix(buf, v_layout.row_labels[row].as_deref(), y_tick_w);
        let base = row * plot_w;
        let row_chars: Vec<char> = cells[base..base + plot_w]
            .iter()
            .map(|c| c.map_or(' ', |(lvl, _)| BUBBLE_GLYPHS[lvl]))
            .collect();
        let row_colors: Vec<Option<(u8, u8, u8)>> = cells[base..base + plot_w]
            .iter()
            .map(|c| c.map(|(_, s_idx)| series_rgb(s_idx)))
            .collect();
        write_colored_char_row(buf, &row_chars, &row_colors, config.color);
        buf.push('\n');
    }

    write_x_axis(
        buf,
        axis_col,
        plot_x,
        plot_w,
        &h_layout.ticks,
        &chart.x_label,
    );
}

/* -------------------------------------------------------------------------- */
/* Pie and Donut charts (proportional segmented bar + aligned legend)         */
/* -------------------------------------------------------------------------- */

fn render_pie_or_donut(
    model: &ChartModel,
    chart: &PieChart,
    config: RenderConfig,
    buf: &mut String,
) {
    if chart.slices.is_empty() || !chart.total.is_finite() || chart.total <= 0.0 {
        return;
    }

    let bar_w = config.cols.max(MIN_PLOT_WIDTH);
    write_heading(buf, &model.heading, bar_w);

    if chart.donut {
        let _ = writeln!(buf, "Total: {}", format_value(chart.total));
    }

    let values: Vec<f64> = chart.slices.iter().map(|s| s.value.max(0.0)).collect();
    let widths = allocate_proportional_widths(&values, bar_w);
    for (idx, &seg_w) in widths.iter().enumerate() {
        if seg_w == 0 {
            continue;
        }
        if config.color {
            push_fg(buf, series_rgb(idx));
            buf.extend(repeat_n('█', seg_w));
            push_reset(buf);
        } else {
            buf.extend(repeat_n(stack_shade(idx), seg_w));
        }
    }
    buf.push('\n');

    // Aligned legend underneath: swatch, name, percentage, and formatted value.
    let pct_strs: Vec<String> = chart
        .slices
        .iter()
        .map(|s| {
            let pct = (s.value / chart.total * 100.0).clamp(0.0, 100.0);
            format!("{pct:.1}%")
        })
        .collect();
    let val_strs: Vec<String> = chart
        .slices
        .iter()
        .map(|s| format!("({})", format_value(s.value)))
        .collect();

    let max_pct_w = pct_strs.iter().map(|s| display_width(s)).max().unwrap_or(4);
    let max_val_w = val_strs.iter().map(|s| display_width(s)).max().unwrap_or(3);
    let clean_names: Vec<String> = chart
        .slices
        .iter()
        .map(|s| sanitize_label(&s.name))
        .collect();
    let raw_name_w = clean_names
        .iter()
        .map(|s| display_width(s))
        .max()
        .unwrap_or(1)
        .max(1);
    // Reserve: swatch(1) + sp(1) + name + "  "(2) + pct + "  "(2) + val.
    let name_cap = bar_w.saturating_sub(6 + max_pct_w + max_val_w).max(6);
    let name_w = raw_name_w.min(name_cap);

    for (idx, ((raw_name, pct), val)) in clean_names
        .iter()
        .zip(pct_strs.iter())
        .zip(val_strs.iter())
        .enumerate()
    {
        let swatch = if config.color {
            SWATCH
        } else {
            stack_shade(idx)
        };
        if config.color {
            push_fg(buf, series_rgb(idx));
            buf.push(swatch);
            push_reset(buf);
        } else {
            buf.push(swatch);
        }
        buf.push(' ');

        let disp_name = truncate_to_width(raw_name, name_w);
        let nw = display_width(&disp_name);
        buf.push_str(&disp_name);
        if nw < name_w {
            push_spaces(buf, name_w - nw);
        }
        buf.push_str("  ");

        let pw = display_width(pct);
        if pw < max_pct_w {
            push_spaces(buf, max_pct_w - pw);
        }
        buf.push_str(pct);
        buf.push_str("  ");
        buf.push_str(val);
        buf.push('\n');
    }
}

/* -------------------------------------------------------------------------- */
/* Sparkline chart (compact single-row strips with aligned stats)             */
/* -------------------------------------------------------------------------- */

/** Downsample `values` via bin-averaging when `values.len() > target_width`. */
fn downsample_sparkline(values: &[f64], target_width: usize) -> Vec<f64> {
    let n = values.len();
    if target_width == 0 || n <= target_width {
        return values.to_vec();
    }
    let mut out = Vec::with_capacity(target_width);
    for b in 0..target_width {
        let start = b * n / target_width;
        let end = ((b + 1) * n / target_width).max(start + 1).min(n);
        let slice = &values[start..end];
        let sum: f64 = slice.iter().copied().sum();
        out.push(sum / slice.len() as f64);
    }
    out
}

fn render_sparkline(
    model: &ChartModel,
    chart: &SparklineChart,
    config: RenderConfig,
    buf: &mut String,
) {
    if chart.series.is_empty() {
        return;
    }

    let clean_names: Vec<String> = chart
        .series
        .iter()
        .map(|s| sanitize_label(&s.name))
        .collect();
    let min_strs: Vec<String> = chart.series.iter().map(|s| format_value(s.min)).collect();
    let max_strs: Vec<String> = chart.series.iter().map(|s| format_value(s.max)).collect();
    let last_strs: Vec<String> = chart.series.iter().map(|s| format_value(s.last)).collect();

    let min_w = min_strs.iter().map(|s| display_width(s)).max().unwrap_or(1);
    let max_w = max_strs.iter().map(|s| display_width(s)).max().unwrap_or(1);
    let last_w = last_strs
        .iter()
        .map(|s| display_width(s))
        .max()
        .unwrap_or(1);
    // "min <min>  max <max>  last <last>"
    let stats_w = 4 + min_w + 2 + 4 + max_w + 2 + 5 + last_w;

    let raw_name_w = clean_names
        .iter()
        .map(|s| display_width(s))
        .max()
        .unwrap_or(1)
        .max(1);
    let name_cap = config
        .cols
        .saturating_sub(2 + MIN_PLOT_WIDTH + 2 + stats_w)
        .max(6)
        .min((config.cols / 3).max(6));
    let name_w = raw_name_w.min(name_cap);

    let spark_avail = config
        .cols
        .saturating_sub(name_w + 2 + 2 + stats_w)
        .max(MIN_PLOT_WIDTH);
    let max_len = chart
        .series
        .iter()
        .map(|s| s.values.len())
        .max()
        .unwrap_or(1);
    let strip_col_w = max_len.min(spark_avail).max(1);
    let total_w = name_w + 2 + strip_col_w + 2 + stats_w;

    write_heading(buf, &model.heading, total_w);

    for (s_idx, series) in chart.series.iter().enumerate() {
        let disp_name = truncate_to_width(&clean_names[s_idx], name_w);
        let nw = display_width(&disp_name);
        if nw < name_w {
            push_spaces(buf, name_w - nw);
        }
        buf.push_str(&disp_name);
        buf.push(' ');
        buf.push(AXIS_V);

        let sampled = downsample_sparkline(&series.values, spark_avail);
        let span = series.max - series.min;
        let is_const = !span.is_finite()
            || span <= f64::EPSILON * series.max.abs().max(series.min.abs()).max(1.0) * 16.0;

        if config.color {
            push_fg(buf, series_rgb(s_idx));
        }
        for &v in &sampled {
            let ch = if is_const || !v.is_finite() {
                V_BLOCKS[3] // '▄' mid-height for constant series
            } else {
                let t = ((v - series.min) / span).clamp(0.0, 1.0);
                let idx = (t * 7.0).round().clamp(0.0, 7.0) as usize;
                V_BLOCKS[idx]
            };
            buf.push(ch);
        }
        if config.color {
            push_reset(buf);
        }

        if sampled.len() < strip_col_w {
            push_spaces(buf, strip_col_w - sampled.len());
        }

        buf.push_str("  min ");
        let mw = display_width(&min_strs[s_idx]);
        if mw < min_w {
            push_spaces(buf, min_w - mw);
        }
        buf.push_str(&min_strs[s_idx]);

        buf.push_str("  max ");
        let xw = display_width(&max_strs[s_idx]);
        if xw < max_w {
            push_spaces(buf, max_w - xw);
        }
        buf.push_str(&max_strs[s_idx]);

        buf.push_str("  last ");
        let lw = display_width(&last_strs[s_idx]);
        if lw < last_w {
            push_spaces(buf, last_w - lw);
        }
        buf.push_str(&last_strs[s_idx]);
        buf.push('\n');
    }
}

/* -------------------------------------------------------------------------- */
/* Heatmap chart                                                              */
/* -------------------------------------------------------------------------- */

fn render_heatmap(
    model: &ChartModel,
    chart: &HeatmapChart,
    options: &FormatOptions,
    config: RenderConfig,
    buf: &mut String,
) {
    if chart.samples.is_empty() {
        return;
    }

    let (x_is_time, x_date_only) = match chart.x_kind {
        XAxisKind::Time { date_only } => (true, date_only),
        _ => (false, false),
    };

    let has_heading = !sanitize_label(&model.heading).trim().is_empty();
    let has_x_label = !sanitize_label(&chart.x_label).trim().is_empty();
    let y_label_raw = match &chart.y_axis {
        HeatmapYAxis::SingleStripe => "",
        HeatmapYAxis::Numeric { label, .. } | HeatmapYAxis::Category { label, .. } => {
            label.as_str()
        }
    };
    let has_y_label = !sanitize_label(y_label_raw).trim().is_empty();
    let is_multi_series = chart.series_names.len() > 1;
    let show_legend = model.show_legend || is_multi_series;
    let preliminary_legend_lines = if show_legend {
        format_legend_lines(&chart.series_names, config.cols, 0, config).len()
    } else {
        0
    };
    let show_key_bar = !is_multi_series || !config.color;
    let overhead = usize::from(has_heading)
        + preliminary_legend_lines
        + usize::from(show_key_bar)
        + usize::from(has_y_label)
        + 2
        + usize::from(has_x_label);

    let explicit_bins = if options.chart_bins > 0 {
        Some(
            usize::try_from(options.chart_bins)
                .unwrap_or(MAX_DIMENSION)
                .max(1),
        )
    } else {
        None
    };

    let avail_h = config.rows.saturating_sub(overhead).max(MIN_PLOT_HEIGHT);
    let max_y_bins = match &chart.y_axis {
        HeatmapYAxis::SingleStripe => 1,
        HeatmapYAxis::Category { categories, .. } => categories.len().max(1),
        HeatmapYAxis::Numeric { .. } => match explicit_bins {
            Some(b) => b.min(avail_h).max(1),
            None => avail_h,
        },
    };

    // Estimate Y gutter width before binning X so X bins fit the remaining terminal width.
    let (y_tick_w, display_y_cats) = match &chart.y_axis {
        HeatmapYAxis::SingleStripe => (0usize, Vec::new()),
        HeatmapYAxis::Category { categories, .. } => {
            let clean: Vec<String> = categories.iter().map(|c| sanitize_label(c)).collect();
            let raw_w = clean
                .iter()
                .map(|c| display_width(c))
                .max()
                .unwrap_or(1)
                .max(1);
            let cap = config
                .cols
                .saturating_sub(MIN_PLOT_WIDTH + 2)
                .max(8)
                .min((config.cols / 2).max(8));
            let w = raw_w.min(cap);
            let truncated = clean.iter().map(|c| truncate_to_width(c, w)).collect();
            (w, truncated)
        }
        HeatmapYAxis::Numeric {
            is_time, date_only, ..
        } => {
            let y_vals: Vec<f64> = chart
                .samples
                .iter()
                .filter_map(|s| match s.y {
                    super::model::HeatmapYVal::Numeric(v) => Some(v),
                    _ => None,
                })
                .collect();
            let preview_bins =
                HeatmapAxisBins::from_values(&y_vals, max_y_bins, *is_time, *date_only);
            let y_target = (preview_bins.count / 3).clamp(2, 7);
            let preview_ticks = preview_bins.ticks(y_target, *is_time, *date_only);
            let w = preview_ticks
                .iter()
                .map(|t| display_width(&t.label))
                .max()
                .unwrap_or(1)
                .max(1);
            (w, Vec::new())
        }
    };

    let prelim_plot_x = if y_tick_w == 0 { 1 } else { y_tick_w + 2 };
    let avail_w = config
        .cols
        .saturating_sub(prelim_plot_x)
        .max(MIN_PLOT_WIDTH);
    let max_x_bins = match explicit_bins {
        Some(b) => b.min(avail_w).max(1),
        None => avail_w,
    };

    let binned = chart.bin(max_x_bins, max_y_bins);
    let plot_w = binned.x_count.max(1);
    let plot_h = binned.y_count.max(1);

    // Build Y row labels (row 0 = top of screen).
    let (y_row_labels, actual_y_tick_w) = match &chart.y_axis {
        HeatmapYAxis::SingleStripe => (vec![None; plot_h], 0usize),
        HeatmapYAxis::Category { .. } => {
            let labels: Vec<Option<String>> = (0..plot_h)
                .map(|r| display_y_cats.get(r).cloned())
                .collect();
            (labels, y_tick_w)
        }
        HeatmapYAxis::Numeric {
            is_time, date_only, ..
        } => {
            let mut labels = vec![None; plot_h];
            if let Some(y_bins) = &binned.y_bins {
                let target = if plot_h <= 4 {
                    2
                } else {
                    (plot_h / 3).clamp(2, 7)
                };
                for tick in y_bins.ticks(target, *is_time, *date_only) {
                    let row = heatmap_pos_to_row(tick.pos, y_bins, plot_h);
                    if labels[row].is_none() {
                        labels[row] = Some(tick.label);
                    }
                }
            }
            let w = labels
                .iter()
                .flatten()
                .map(|s| display_width(s))
                .max()
                .unwrap_or(y_tick_w)
                .max(1);
            (labels, w)
        }
    };

    let (axis_col, plot_x) = if actual_y_tick_w == 0 {
        (0, 1)
    } else {
        (actual_y_tick_w + 1, actual_y_tick_w + 2)
    };
    let total_w = plot_x + plot_w;
    let legend_w = config.cols.max(total_w);

    // Compute per-series maxima for multi-series color mixing.
    let mut series_max = vec![0.0_f64; binned.series_count];
    for y in 0..binned.y_count {
        for x in 0..binned.x_count {
            for (s, max_slot) in series_max.iter_mut().enumerate() {
                let w = binned.cell(x, y, s);
                if w > *max_slot {
                    *max_slot = w;
                }
            }
        }
    }

    // Build X ticks aligned to binned tile centers or boundaries.
    let x_probe = binned.x_bins.ticks(6, x_is_time, x_date_only);
    let est_x_w = x_probe
        .iter()
        .map(|t| display_width(&t.label))
        .max()
        .unwrap_or(3)
        .max(2);
    let x_target = (plot_w / (est_x_w + 3)).clamp(2, 8);
    let x_ticks: Vec<(usize, String)> = binned
        .x_bins
        .ticks(x_target, x_is_time, x_date_only)
        .into_iter()
        .map(|t| (heatmap_pos_to_col(t.pos, &binned.x_bins, plot_w), t.label))
        .collect();

    write_heading(buf, &model.heading, total_w);
    if show_legend {
        for line in format_legend_lines(&chart.series_names, legend_w, plot_x, config) {
            buf.push_str(&line);
            buf.push('\n');
        }
    }
    if show_key_bar {
        write_heatmap_key_bar(
            buf,
            &chart.value_label,
            binned.max_cell_total,
            plot_x,
            config,
        );
    }
    write_y_label(buf, y_label_raw, actual_y_tick_w);

    for (screen_row, y_label) in y_row_labels.iter().enumerate() {
        write_y_axis_prefix(buf, y_label.as_deref(), actual_y_tick_w);
        // Numeric Y increases upward; categorical Y follows first-seen top-to-bottom order.
        let y_bin = match chart.y_axis {
            HeatmapYAxis::Numeric { .. } => plot_h - 1 - screen_row,
            HeatmapYAxis::SingleStripe | HeatmapYAxis::Category { .. } => screen_row,
        };
        write_heatmap_row(buf, &binned, y_bin, &series_max, config);
        buf.push('\n');
    }

    write_x_axis(buf, axis_col, plot_x, plot_w, &x_ticks, &chart.x_label);
}

fn heatmap_pos_to_col(pos: f64, bins: &HeatmapAxisBins, plot_w: usize) -> usize {
    if plot_w <= 1 {
        return 0;
    }
    if bins.equal_spacing && bins.step > 0.0 {
        (((pos - bins.min) / bins.step) - 0.5)
            .round()
            .clamp(0.0, (plot_w - 1) as f64) as usize
    } else {
        project_x_to_col(pos, bins.min, bins.max, plot_w)
    }
}

fn heatmap_pos_to_row(pos: f64, bins: &HeatmapAxisBins, plot_h: usize) -> usize {
    if plot_h <= 1 {
        return 0;
    }
    if bins.equal_spacing && bins.step > 0.0 {
        let bin_idx = (((pos - bins.min) / bins.step) - 0.5)
            .round()
            .clamp(0.0, (plot_h - 1) as f64) as usize;
        plot_h - 1 - bin_idx
    } else {
        project_y_to_row(pos, bins.min, bins.max, plot_h)
    }
}

fn blend_over_surface(target: (f64, f64, f64), alpha: f64) -> (u8, u8, u8) {
    let a = alpha.clamp(0.0, 1.0);
    let r = HEATMAP_SURFACE_RGB.0 + (target.0 - HEATMAP_SURFACE_RGB.0) * a;
    let g = HEATMAP_SURFACE_RGB.1 + (target.1 - HEATMAP_SURFACE_RGB.1) * a;
    let b = HEATMAP_SURFACE_RGB.2 + (target.2 - HEATMAP_SURFACE_RGB.2) * a;
    (
        r.round().clamp(0.0, 255.0) as u8,
        g.round().clamp(0.0, 255.0) as u8,
        b.round().clamp(0.0, 255.0) as u8,
    )
}

fn heatmap_single_rgb(share: f64) -> (u8, u8, u8) {
    let (r, g, b) = series_rgb(0);
    let alpha = HEATMAP_MIN_ALPHA + (1.0 - HEATMAP_MIN_ALPHA) * share.clamp(0.0, 1.0);
    blend_over_surface((f64::from(r), f64::from(g), f64::from(b)), alpha)
}

fn heatmap_tile_rgb(
    binned: &BinnedHeatmap,
    x_bin: usize,
    y_bin: usize,
    series_max: &[f64],
) -> Option<(u8, u8, u8)> {
    if binned.series_count <= 1 {
        let total = binned.cell_total(x_bin, y_bin);
        if total <= 0.0 || binned.max_cell_total <= 0.0 {
            return None;
        }
        let share = (total / binned.max_cell_total).clamp(0.0, 1.0);
        return Some(heatmap_single_rgb(share));
    }

    let mut sum_shares = 0.0_f64;
    let mut max_share = 0.0_f64;
    let mut mix_r = 0.0_f64;
    let mut mix_g = 0.0_f64;
    let mut mix_b = 0.0_f64;

    for (s, &s_max) in series_max.iter().enumerate() {
        if s_max <= 0.0 {
            continue;
        }
        let w = binned.cell(x_bin, y_bin, s);
        if w <= 0.0 {
            continue;
        }
        let share = (w / s_max).clamp(0.0, 1.0);
        let (r, g, b) = series_rgb(s);
        mix_r += share * f64::from(r);
        mix_g += share * f64::from(g);
        mix_b += share * f64::from(b);
        sum_shares += share;
        if share > max_share {
            max_share = share;
        }
    }

    if sum_shares <= 0.0 {
        return None;
    }
    let avg = (mix_r / sum_shares, mix_g / sum_shares, mix_b / sum_shares);
    let alpha = HEATMAP_MIN_ALPHA + (1.0 - HEATMAP_MIN_ALPHA) * max_share.clamp(0.0, 1.0);
    Some(blend_over_surface(avg, alpha))
}

fn write_heatmap_key_bar(
    buf: &mut String,
    value_label: &str,
    max_total: f64,
    indent: usize,
    config: RenderConfig,
) {
    let clean = sanitize_label(value_label);
    let trimmed = clean.trim();
    let max_str = format_value(max_total);
    let ramp_w = if config.color { 8 } else { SHADE_RAMP.len() };
    let label_prefix_w = if trimmed.is_empty() {
        0
    } else {
        display_width(trimmed) + 1
    };
    let key_w = label_prefix_w + 2 + ramp_w + 1 + display_width(&max_str);
    let pad = if indent + key_w <= config.cols {
        indent
    } else {
        0
    };
    push_spaces(buf, pad);
    if !trimmed.is_empty() {
        buf.push_str(trimmed);
        buf.push(' ');
    }
    buf.push_str("0 ");
    if config.color {
        const STEPS: usize = 8;
        for step in 0..STEPS {
            let rgb = if step == 0 {
                (
                    HEATMAP_SURFACE_RGB.0 as u8,
                    HEATMAP_SURFACE_RGB.1 as u8,
                    HEATMAP_SURFACE_RGB.2 as u8,
                )
            } else {
                heatmap_single_rgb(step as f64 / (STEPS - 1) as f64)
            };
            push_bg(buf, rgb);
            buf.push(' ');
        }
        push_reset(buf);
    } else {
        buf.extend(SHADE_RAMP);
    }
    buf.push(' ');
    buf.push_str(&max_str);
    buf.push('\n');
}

fn write_heatmap_row(
    buf: &mut String,
    binned: &BinnedHeatmap,
    y_bin: usize,
    series_max: &[f64],
    config: RenderConfig,
) {
    if config.color {
        let tiles: Vec<Option<(u8, u8, u8)>> = (0..binned.x_count)
            .map(|x_bin| heatmap_tile_rgb(binned, x_bin, y_bin, series_max))
            .collect();
        let Some(last) = tiles.iter().rposition(Option::is_some) else {
            return;
        };
        let mut active_bg: Option<(u8, u8, u8)> = None;
        for &tile in &tiles[..=last] {
            if tile != active_bg {
                match tile {
                    Some(rgb) => push_bg(buf, rgb),
                    None => push_reset(buf),
                }
                active_bg = tile;
            }
            buf.push(' ');
        }
        if active_bg.is_some() {
            push_reset(buf);
        }
        return;
    }

    let max_total = binned.max_cell_total;
    let row_chars: Vec<char> = (0..binned.x_count)
        .map(|x_bin| {
            let total = binned.cell_total(x_bin, y_bin);
            if total <= 0.0 || max_total <= 0.0 {
                ' '
            } else {
                let share = (total / max_total).clamp(0.0, 1.0);
                let idx = ((share * SHADE_RAMP.len() as f64).ceil() as usize)
                    .clamp(1, SHADE_RAMP.len())
                    - 1;
                SHADE_RAMP[idx]
            }
        })
        .collect();
    if let Some(last) = row_chars.iter().rposition(|&c| c != ' ') {
        buf.extend(&row_chars[..=last]);
    }
}

#[cfg(test)]
mod tests {
    use super::super::model::{
        BoxSummary, BubblePoint, BubbleSeries, HeatmapSample, HeatmapYVal, HistogramBin, PieSlice,
        SeriesData, SparklineSeries,
    };
    use super::*;
    use coordinator_fileformat::options::ChartColor;

    fn render_to_string(
        model: Option<&ChartModel>,
        options: &FormatOptions,
        ctx: TerminalContext,
    ) -> String {
        let mut out = Vec::new();
        render_text(model, options, ctx, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    fn plain_options() -> FormatOptions {
        FormatOptions {
            chart_color: ChartColor::Off,
            chart_text_cols: 60,
            chart_text_rows: 16,
            ..FormatOptions::default()
        }
    }

    #[test]
    fn none_model_writes_nothing() {
        let text = render_to_string(None, &plain_options(), TerminalContext::default());
        assert!(text.is_empty());
    }

    #[test]
    fn line_chart_unicode_uses_braille_and_blank_braille_padding() {
        let model = ChartModel {
            heading: "Trend".to_owned(),
            show_legend: false,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Line,
                x_kind: XAxisKind::Numeric,
                x_label: "step".to_owned(),
                y_label: "val".to_owned(),
                categories: Vec::new(),
                series: vec![SeriesData {
                    name: "val".to_owned(),
                    points: vec![(0.0, 0.0), (5.0, 50.0), (10.0, 100.0)],
                }],
            }),
        };
        let rendered = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(rendered.contains("Trend"));
        assert!(rendered.contains("val"));
        assert!(rendered.contains("step"));
        assert!(rendered.contains('└'));
        assert!(rendered.contains('┤'));
        assert!(rendered.contains('┬'));
        assert!(rendered.contains(BRAILLE_BLANK));
        assert!(
            rendered
                .chars()
                .any(|c| ('\u{2801}'..='\u{28FF}').contains(&c))
        );
        assert!(!rendered.contains("\x1b["));
    }

    #[test]
    fn area_chart_fills_braille_under_curve_with_optional_color() {
        let mut opts = plain_options();
        opts.chart_color = ChartColor::On;
        let model = ChartModel {
            heading: "Traffic".to_owned(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Area,
                x_kind: XAxisKind::Numeric,
                x_label: "hour".to_owned(),
                y_label: "req".to_owned(),
                categories: Vec::new(),
                series: vec![
                    SeriesData {
                        name: "web".to_owned(),
                        points: vec![(0.0, 10.0), (5.0, 80.0), (10.0, 40.0)],
                    },
                    SeriesData {
                        name: "api".to_owned(),
                        points: vec![(0.0, 5.0), (5.0, 30.0), (10.0, 60.0)],
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &opts, TerminalContext::default());
        assert!(rendered.contains("Traffic"));
        assert!(rendered.contains("web"));
        assert!(rendered.contains("api"));
        assert!(rendered.contains('\u{28FF}'));
        assert!(rendered.contains("\x1b[38;2;"));
    }

    #[test]
    fn step_chart_uses_box_drawing_for_single_and_braille_for_multi() {
        let single = ChartModel {
            heading: "Step".to_owned(),
            show_legend: false,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Step,
                x_kind: XAxisKind::Numeric,
                x_label: "t".to_owned(),
                y_label: "rate".to_owned(),
                categories: Vec::new(),
                series: vec![SeriesData {
                    name: "rate".to_owned(),
                    points: vec![(0.0, 10.0), (5.0, 50.0), (10.0, 20.0)],
                }],
            }),
        };
        let rendered =
            render_to_string(Some(&single), &plain_options(), TerminalContext::default());
        assert!(rendered.contains('─'));
        assert!(rendered.contains('│'));
        assert!(rendered.chars().any(|c| matches!(c, '┌' | '┐' | '└' | '┘')));

        let multi = ChartModel {
            heading: String::new(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Step,
                x_kind: XAxisKind::Numeric,
                x_label: "t".to_owned(),
                y_label: String::new(),
                categories: Vec::new(),
                series: vec![
                    SeriesData {
                        name: "a".to_owned(),
                        points: vec![(0.0, 10.0), (5.0, 40.0), (10.0, 20.0)],
                    },
                    SeriesData {
                        name: "b".to_owned(),
                        points: vec![(0.0, 30.0), (5.0, 15.0), (10.0, 50.0)],
                    },
                ],
            }),
        };
        let multi_out =
            render_to_string(Some(&multi), &plain_options(), TerminalContext::default());
        assert!(
            multi_out
                .chars()
                .any(|c| ('\u{2801}'..='\u{28FF}').contains(&c))
        );
    }

    #[test]
    fn stacked_bars_render_horizontal_and_vertical_shades_and_totals() {
        let h_model = ChartModel {
            heading: "Channels".to_owned(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::StackedBar,
                x_kind: XAxisKind::Category,
                x_label: "region".to_owned(),
                y_label: "sales".to_owned(),
                categories: vec!["North".to_owned(), "South".to_owned()],
                series: vec![
                    SeriesData {
                        name: "s1".to_owned(),
                        points: vec![(0.0, 60.0), (1.0, 20.0)],
                    },
                    SeriesData {
                        name: "s2".to_owned(),
                        points: vec![(0.0, 40.0), (1.0, 30.0)],
                    },
                ],
            }),
        };
        let h_out = render_to_string(Some(&h_model), &plain_options(), TerminalContext::default());
        assert!(h_out.contains("North"));
        assert!(h_out.contains("100"));
        assert!(h_out.contains("50"));
        assert!(h_out.contains('█'));
        assert!(h_out.contains('▓'));

        let v_model = ChartModel {
            heading: String::new(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::StackedBar,
                x_kind: XAxisKind::Numeric,
                x_label: "q".to_owned(),
                y_label: "rev".to_owned(),
                categories: Vec::new(),
                series: vec![
                    SeriesData {
                        name: "s1".to_owned(),
                        points: vec![(1.0, 30.0), (2.0, 40.0)],
                    },
                    SeriesData {
                        name: "s2".to_owned(),
                        points: vec![(1.0, 20.0), (2.0, 60.0)],
                    },
                ],
            }),
        };
        let v_out = render_to_string(Some(&v_model), &plain_options(), TerminalContext::default());
        assert!(v_out.contains("s1"));
        assert!(v_out.contains("s2"));
        assert!(v_out.contains('█'));
        assert!(v_out.contains('▓'));
    }

    #[test]
    fn stacked_area_renders_distinct_shades_in_monochrome_and_color_when_enabled() {
        let model = ChartModel {
            heading: "Mix".to_owned(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::StackedArea,
                x_kind: XAxisKind::Numeric,
                x_label: "day".to_owned(),
                y_label: "users".to_owned(),
                categories: Vec::new(),
                series: vec![
                    SeriesData {
                        name: "free".to_owned(),
                        points: vec![(1.0, 20.0), (2.0, 30.0), (3.0, 25.0)],
                    },
                    SeriesData {
                        name: "pro".to_owned(),
                        points: vec![(1.0, 10.0), (2.0, 25.0), (3.0, 45.0)],
                    },
                ],
            }),
        };
        let mono = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(mono.contains('█'));
        assert!(mono.contains('▓'));
        assert!(mono.contains("free"));
        assert!(mono.contains("pro"));

        let mut c_opts = plain_options();
        c_opts.chart_color = ChartColor::On;
        let colored = render_to_string(Some(&model), &c_opts, TerminalContext::default());
        assert!(colored.contains("\x1b[38;2;"));
    }

    #[test]
    fn histogram_renders_vertical_blocks_and_bin_edges() {
        let model = ChartModel {
            heading: "Latency".to_owned(),
            show_legend: false,
            content: ChartContent::Histogram(HistogramChart {
                x_label: "ms".to_owned(),
                series_names: vec!["ms".to_owned()],
                bins: vec![
                    HistogramBin {
                        start: 0.0,
                        end: 10.0,
                        counts: vec![5],
                    },
                    HistogramBin {
                        start: 10.0,
                        end: 20.0,
                        counts: vec![12],
                    },
                    HistogramBin {
                        start: 20.0,
                        end: 30.0,
                        counts: vec![4],
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(rendered.contains("Latency"));
        assert!(rendered.contains("count"));
        assert!(rendered.contains("ms"));
        assert!(rendered.chars().any(|c| V_BLOCKS.contains(&c)));
    }

    #[test]
    fn boxplot_renders_whiskers_iqr_box_and_median() {
        let model = ChartModel {
            heading: "Response".to_owned(),
            show_legend: false,
            content: ChartContent::Boxplot(BoxplotChart {
                group_label: "service".to_owned(),
                value_label: "ms".to_owned(),
                boxes: vec![
                    BoxSummary {
                        name: "auth".to_owned(),
                        min: 10.0,
                        q1: 25.0,
                        median: 40.0,
                        q3: 60.0,
                        max: 90.0,
                        count: 50,
                    },
                    BoxSummary {
                        name: "const".to_owned(),
                        min: 50.0,
                        q1: 50.0,
                        median: 50.0,
                        q3: 50.0,
                        max: 50.0,
                        count: 1,
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(rendered.contains("auth"));
        assert!(rendered.contains("const"));
        assert!(rendered.contains('├'));
        assert!(rendered.contains('┤'));
        assert!(rendered.contains('█'));
        assert!(rendered.contains('┃'));
    }

    #[test]
    fn candlestick_renders_bull_bear_doji_and_wicks() {
        let mut opts = plain_options();
        opts.chart_color = ChartColor::On;
        let model = ChartModel {
            heading: "OHLC".to_owned(),
            show_legend: false,
            content: ChartContent::Candlestick(CandlestickChart {
                x_kind: XAxisKind::Numeric,
                x_label: "day".to_owned(),
                y_label: "price".to_owned(),
                categories: Vec::new(),
                candles: vec![
                    Candle {
                        x: 1.0,
                        open: 100.0,
                        high: 130.0,
                        low: 90.0,
                        close: 120.0,
                    },
                    Candle {
                        x: 2.0,
                        open: 120.0,
                        high: 125.0,
                        low: 85.0,
                        close: 95.0,
                    },
                    Candle {
                        x: 3.0,
                        open: 105.0,
                        high: 115.0,
                        low: 95.0,
                        close: 105.0,
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &opts, TerminalContext::default());
        assert!(rendered.contains('█'));
        assert!(rendered.contains('▓'));
        assert!(rendered.contains('─'));
        assert!(rendered.contains('│'));
        assert!(rendered.contains("\x1b[38;2;46;160;67m"));
        assert!(rendered.contains("\x1b[38;2;248;81;73m"));
    }

    #[test]
    fn bubble_chart_scales_circle_glyphs_and_displays_size_note() {
        let model = ChartModel {
            heading: "Markets".to_owned(),
            show_legend: true,
            content: ChartContent::Bubble(BubbleChart {
                x_kind: XAxisKind::Numeric,
                x_label: "growth".to_owned(),
                y_label: "margin".to_owned(),
                size_label: "rev".to_owned(),
                series: vec![BubbleSeries {
                    name: "core".to_owned(),
                    points: vec![
                        BubblePoint {
                            x: 1.0,
                            y: 10.0,
                            size: 1.0,
                        },
                        BubblePoint {
                            x: 5.0,
                            y: 50.0,
                            size: 50.0,
                        },
                        BubblePoint {
                            x: 10.0,
                            y: 90.0,
                            size: 100.0,
                        },
                    ],
                }],
            }),
        };
        let rendered = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(rendered.contains("Markets"));
        assert!(rendered.contains("rev:"));
        assert!(rendered.contains('·'));
        assert!(rendered.contains('●'));
    }

    #[test]
    fn pie_and_donut_render_segmented_bar_total_and_aligned_legend() {
        let pie = ChartModel {
            heading: "Share".to_owned(),
            show_legend: false,
            content: ChartContent::Pie(PieChart {
                donut: false,
                label_name: "src".to_owned(),
                value_name: "hits".to_owned(),
                total: 10_000.0,
                slices: vec![
                    PieSlice {
                        name: "Direct".to_owned(),
                        value: 4400.0,
                    },
                    PieSlice {
                        name: "Organic".to_owned(),
                        value: 5600.0,
                    },
                ],
            }),
        };
        let pie_out = render_to_string(Some(&pie), &plain_options(), TerminalContext::default());
        assert!(pie_out.contains("Direct"));
        assert!(pie_out.contains("44.0%"));
        assert!(pie_out.contains("(4400)"));
        assert!(!pie_out.contains("Total:"));

        let donut = ChartModel {
            heading: "Share".to_owned(),
            show_legend: false,
            content: ChartContent::Pie(PieChart {
                donut: true,
                label_name: "src".to_owned(),
                value_name: "hits".to_owned(),
                total: 10_000.0,
                slices: vec![
                    PieSlice {
                        name: "Direct".to_owned(),
                        value: 4400.0,
                    },
                    PieSlice {
                        name: "Organic".to_owned(),
                        value: 5600.0,
                    },
                ],
            }),
        };
        let donut_out =
            render_to_string(Some(&donut), &plain_options(), TerminalContext::default());
        assert!(donut_out.contains("Total: 10000"));
        assert!(donut_out.contains("56.0%"));
    }

    #[test]
    fn sparkline_renders_strips_constant_mid_height_and_stats() {
        let model = ChartModel {
            heading: "Metrics".to_owned(),
            show_legend: false,
            content: ChartContent::Sparkline(SparklineChart {
                series: vec![
                    SparklineSeries {
                        name: "cpu".to_owned(),
                        values: vec![10.0, 25.0, 50.0, 90.0, 40.0],
                        min: 10.0,
                        max: 90.0,
                        last: 40.0,
                    },
                    SparklineSeries {
                        name: "flat".to_owned(),
                        values: vec![7.0, 7.0, 7.0],
                        min: 7.0,
                        max: 7.0,
                        last: 7.0,
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(rendered.contains("cpu"));
        assert!(rendered.contains("flat"));
        assert!(rendered.contains("min"));
        assert!(rendered.contains("max"));
        assert!(rendered.contains("last"));
        assert!(rendered.contains("▄▄▄"));
    }

    #[test]
    fn scatter_multi_series_emits_legend_and_ansi_colors() {
        let mut opts = plain_options();
        opts.chart_color = ChartColor::On;
        let model = ChartModel {
            heading: String::new(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Scatter,
                x_kind: XAxisKind::Numeric,
                x_label: "x".to_owned(),
                y_label: String::new(),
                categories: Vec::new(),
                series: vec![
                    SeriesData {
                        name: "alpha".to_owned(),
                        points: vec![(1.0, 2.0), (3.0, 8.0)],
                    },
                    SeriesData {
                        name: "beta".to_owned(),
                        points: vec![(2.0, 6.0), (4.0, 1.0)],
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &opts, TerminalContext::default());
        assert!(rendered.contains("alpha"));
        assert!(rendered.contains("beta"));
        assert!(rendered.contains("\x1b[38;2;"));
        assert!(rendered.contains("\x1b[0m"));
    }

    #[test]
    fn horizontal_bars_render_values_cjk_and_negative_zero_axis() {
        let model = ChartModel {
            heading: "Sales".to_owned(),
            show_legend: false,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Bar,
                x_kind: XAxisKind::Category,
                x_label: "item".to_owned(),
                y_label: "delta".to_owned(),
                categories: vec!["東京".to_owned(), "Loss".to_owned(), "Zero".to_owned()],
                series: vec![SeriesData {
                    name: "delta".to_owned(),
                    points: vec![(0.0, 100.0), (1.0, -50.0), (2.0, 0.0)],
                }],
            }),
        };
        let rendered = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(rendered.contains("東京"));
        assert!(rendered.contains("100"));
        assert!(rendered.contains("-50"));
        assert!(rendered.contains('│'));
        assert!(rendered.contains('█'));
    }

    #[test]
    fn vertical_bars_expand_width_for_many_series_and_use_vertical_blocks() {
        let mut opts = plain_options();
        opts.chart_text_cols = 20;
        let series: Vec<SeriesData> = (0..6)
            .map(|s| SeriesData {
                name: format!("s{s}"),
                points: vec![(1.0, (s + 1) as f64 * 10.0), (2.0, (6 - s) as f64 * 10.0)],
            })
            .collect();
        let model = ChartModel {
            heading: String::new(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Bar,
                x_kind: XAxisKind::Numeric,
                x_label: "bucket".to_owned(),
                y_label: "val".to_owned(),
                categories: Vec::new(),
                series,
            }),
        };
        let rendered = render_to_string(Some(&model), &opts, TerminalContext::default());
        assert!(rendered.chars().any(|c| V_BLOCKS.contains(&c)));
        assert!(rendered.contains("bucket"));
    }

    #[test]
    fn heatmap_renders_color_on_and_off_modes() {
        let samples = vec![
            HeatmapSample {
                x: 0.0,
                y: HeatmapYVal::Category(0),
                series_idx: 0,
                weight: 1.0,
            },
            HeatmapSample {
                x: 1.0,
                y: HeatmapYVal::Category(0),
                series_idx: 0,
                weight: 5.0,
            },
            HeatmapSample {
                x: 2.0,
                y: HeatmapYVal::Category(1),
                series_idx: 0,
                weight: 10.0,
            },
        ];
        let model = ChartModel {
            heading: "Activity".to_owned(),
            show_legend: false,
            content: ChartContent::Heatmap(HeatmapChart {
                x_kind: XAxisKind::Numeric,
                x_label: "hour".to_owned(),
                y_axis: HeatmapYAxis::Category {
                    label: "host".to_owned(),
                    categories: vec!["web-1".to_owned(), "web-2".to_owned()],
                },
                value_label: "hits".to_owned(),
                series_names: vec!["hits".to_owned()],
                samples,
            }),
        };

        let uni_off = render_to_string(Some(&model), &plain_options(), TerminalContext::default());
        assert!(uni_off.contains("hits 0 ░▒▓█ 10"));
        assert!(uni_off.contains("web-1"));
        assert!(uni_off.contains("web-2"));

        let mut color_opts = plain_options();
        color_opts.chart_color = ChartColor::On;
        let color_on = render_to_string(Some(&model), &color_opts, TerminalContext::default());
        assert!(color_on.contains("\x1b[48;2;"));
        assert!(color_on.contains("\x1b[0m"));
    }

    #[test]
    fn heatmap_multi_series_mixes_colors_and_shows_legend() {
        let mut opts = plain_options();
        opts.chart_color = ChartColor::On;
        let model = ChartModel {
            heading: String::new(),
            show_legend: true,
            content: ChartContent::Heatmap(HeatmapChart {
                x_kind: XAxisKind::Numeric,
                x_label: "t".to_owned(),
                y_axis: HeatmapYAxis::SingleStripe,
                value_label: String::new(),
                series_names: vec!["ok".to_owned(), "err".to_owned()],
                samples: vec![
                    HeatmapSample {
                        x: 0.0,
                        y: HeatmapYVal::None,
                        series_idx: 0,
                        weight: 10.0,
                    },
                    HeatmapSample {
                        x: 0.0,
                        y: HeatmapYVal::None,
                        series_idx: 1,
                        weight: 5.0,
                    },
                ],
            }),
        };
        let rendered = render_to_string(Some(&model), &opts, TerminalContext::default());
        assert!(rendered.contains("ok"));
        assert!(rendered.contains("err"));
        assert!(rendered.contains("\x1b[48;2;"));
    }

    #[test]
    fn degenerate_constant_and_tiny_dimensions_do_not_panic() {
        let mut tiny = plain_options();
        tiny.chart_text_cols = 4;
        tiny.chart_text_rows = 2;
        let model = ChartModel {
            heading: "Const".to_owned(),
            show_legend: false,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Line,
                x_kind: XAxisKind::Numeric,
                x_label: "x".to_owned(),
                y_label: "y".to_owned(),
                categories: Vec::new(),
                series: vec![SeriesData {
                    name: "y".to_owned(),
                    points: vec![(5.0, 5.0), (5.0, 5.0)],
                }],
            }),
        };
        let rendered = render_to_string(Some(&model), &tiny, TerminalContext::default());
        assert!(!rendered.is_empty());
    }
}
