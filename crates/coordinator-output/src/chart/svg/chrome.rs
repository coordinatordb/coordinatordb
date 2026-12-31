/*!
 * SVG document preamble, theme stylesheets, heading, legend, axes, and gridlines.
 */

use std::fmt::Write as _;

use super::primitives::{
    map_linear, push_num, push_xml_escaped, sample_ramp, series_rgb_dark, series_rgb_light,
    text_px, truncate_label,
};
use crate::chart::model::{StandardChart, XAxisKind};
use crate::chart::ticks::{AxisTicks, Tick, numeric_ticks, time_ticks};

/** Outer padding around the SVG canvas edges in pixels. */
pub(super) const OUTER_PAD: f64 = 16.0;
/** Space reserved at the top when a non-empty heading is rendered. */
pub(super) const HEADING_HEIGHT: f64 = 28.0;
/** Height of one wrapped legend row in pixels. */
pub(super) const LEGEND_ROW_HEIGHT: f64 = 18.0;
/** Legend color swatch side length in pixels. */
pub(super) const LEGEND_SWATCH: f64 = 10.0;
/** Hard ceiling on auto-expanded SVG dimensions to prevent runaway allocations. */
pub(super) const MAX_AUTO_SVG_DIM: usize = 32_768;
/** Number of discrete tonal steps in the single-series heatmap sequential ramp. */
pub(super) const HEATMAP_RAMP_STEPS: usize = 32;

/** Five-stop sequential ramp for single-series heatmaps on light backgrounds. */
pub(super) const HEATMAP_LIGHT_STOPS: [(u8, u8, u8); 5] = [
    (198, 226, 255),
    (116, 185, 247),
    (43, 132, 229),
    (27, 79, 168),
    (14, 34, 92),
];

/** Five-stop sequential ramp for single-series heatmaps on dark backgrounds. */
pub(super) const HEATMAP_DARK_STOPS: [(u8, u8, u8); 5] = [
    (24, 52, 92),
    (27, 94, 168),
    (14, 154, 214),
    (56, 207, 178),
    (250, 224, 83),
];

/* -------------------------------------------------------------------------- */
/* Empty state                                                                */
/* -------------------------------------------------------------------------- */

pub(super) fn render_empty_svg(svg: &mut String, base_w: usize, base_h: usize, heading: &str) {
    let w = base_w.max(64);
    let h = base_h.max(48);
    write_svg_open(svg, w, h, 0, false);
    if !heading.is_empty() {
        write_heading(svg, heading, w as f64);
    }
    let cx = w as f64 * 0.5;
    let cy = h as f64 * 0.5 + 4.0;
    svg.push_str("<text class=\"empty-msg\" x=\"");
    push_num(svg, cx);
    svg.push_str("\" y=\"");
    push_num(svg, cy);
    svg.push_str("\">No data</text>\n</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* SVG preamble, stylesheet, heading, legend, axes, gridlines                 */
/* -------------------------------------------------------------------------- */

pub(super) fn write_svg_open(
    svg: &mut String,
    width: usize,
    height: usize,
    series_count: usize,
    include_heatmap_ramp: bool,
) {
    let _ = writeln!(
        svg,
        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width} {height}\" width=\"{width}\" height=\"{height}\">"
    );
    svg.push_str("<style>\n");
    svg.push_str("svg{--bg:#ffffff;--fg:#1f2328;--muted:#59636e;--grid:#e5e8ec;--axis:#8c959f;--empty:#f3f5f7;--bull:#1a7f37;--bear:#cf222e;font-family:-apple-system,BlinkMacSystemFont,\"Segoe UI\",Roboto,Helvetica,Arial,sans-serif;font-size:12px;background:var(--bg);color:var(--fg)}\n");
    svg.push_str("text{fill:var(--fg);font-variant-numeric:tabular-nums}\n");
    svg.push_str(".bg{fill:var(--bg)}\n");
    svg.push_str(".heading{font-size:15px;font-weight:600;text-anchor:middle}\n");
    svg.push_str(
        ".axis-label{font-size:12px;font-weight:500;fill:var(--muted);text-anchor:middle}\n",
    );
    svg.push_str(".tick{font-size:11px;fill:var(--muted)}\n");
    svg.push_str(".cat-label{font-size:11px;fill:var(--fg)}\n");
    svg.push_str(".empty-msg{font-size:13px;fill:var(--muted);text-anchor:middle}\n");
    svg.push_str(".grid line{stroke:var(--grid);stroke-width:1}\n");
    svg.push_str(".axes line{stroke:var(--axis);stroke-width:1}\n");
    svg.push_str(".zero-line{stroke:var(--axis);stroke-width:1.2}\n");
    svg.push_str(
        ".lines polyline{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}\n",
    );
    svg.push_str(".areas polygon{stroke:none}\n");
    svg.push_str(".hover-pts circle{fill-opacity:0;stroke-opacity:0;cursor:pointer}\n");
    svg.push_str(".hover-pts circle:hover{fill-opacity:0.95;stroke:var(--bg);stroke-width:1.5;stroke-opacity:1}\n");
    svg.push_str(".scatter circle{fill-opacity:0.85;stroke:var(--bg);stroke-width:0.75}\n");
    svg.push_str(".bubbles circle{fill-opacity:0.55;stroke-width:1.5}\n");
    svg.push_str(".bars rect{shape-rendering:crispEdges}\n");
    svg.push_str(".bar-vals text{font-size:11px;fill:var(--muted)}\n");
    svg.push_str(".boxplots line{stroke-width:1.5;stroke-linecap:round}\n");
    svg.push_str(".boxplots .box-median{stroke-width:2.5}\n");
    svg.push_str(".boxplots rect{fill-opacity:0.35;stroke-width:1.5}\n");
    svg.push_str(".candles line{stroke-width:1.5}\n");
    svg.push_str(".candles rect{shape-rendering:crispEdges}\n");
    svg.push_str(".candles .candle-bull{stroke:var(--bull);fill:var(--bull)}\n");
    svg.push_str(".candles .candle-bear{stroke:var(--bear);fill:var(--bear)}\n");
    svg.push_str(".slices path,.slices circle{stroke:var(--bg);stroke-width:1.5}\n");
    svg.push_str(
        ".donut-total{font-size:18px;font-weight:600;text-anchor:middle;fill:var(--fg)}\n",
    );
    svg.push_str(".donut-label{font-size:11px;text-anchor:middle;fill:var(--muted)}\n");
    svg.push_str(".spark-base{stroke:var(--grid);stroke-width:1}\n");
    svg.push_str(".spark-lines polyline{fill:none;stroke-width:1.75;stroke-linejoin:round;stroke-linecap:round}\n");
    svg.push_str(".spark-stats{font-size:11px;fill:var(--muted);text-anchor:end}\n");
    svg.push_str(".legend rect{rx:2;ry:2}\n");
    svg.push_str(".legend text{font-size:11px;fill:var(--fg)}\n");
    svg.push_str(".hm-empty{fill:var(--empty)}\n");
    svg.push_str(".hm-frame{fill:none;stroke:var(--axis);stroke-width:1}\n");
    svg.push_str(".tiles rect{shape-rendering:crispEdges}\n");

    // Light-mode series colors.
    for i in 0..series_count {
        let (r, g, b) = series_rgb_light(i);
        let _ = writeln!(
            svg,
            ".lines .m{i},.spark-lines .m{i}{{stroke:#{r:02x}{g:02x}{b:02x}}}.hover-pts .m{i},.scatter .m{i},.bars .m{i},.areas .m{i},.slices .m{i},.spark-dots .m{i},.legend rect.k{i}{{fill:#{r:02x}{g:02x}{b:02x}}}.bubbles .m{i},.boxplots .m{i}{{fill:#{r:02x}{g:02x}{b:02x};stroke:#{r:02x}{g:02x}{b:02x}}}"
        );
    }

    // Light-mode single-series heatmap sequential ramp.
    if include_heatmap_ramp {
        for (idx, &(r, g, b)) in HEATMAP_LIGHT_STOPS.iter().enumerate() {
            let _ = writeln!(svg, ".hm-s{idx}{{stop-color:#{r:02x}{g:02x}{b:02x}}}");
        }
        for step in 1..=HEATMAP_RAMP_STEPS {
            let t = (step - 1) as f64 / (HEATMAP_RAMP_STEPS - 1) as f64;
            let (r, g, b) = sample_ramp(&HEATMAP_LIGHT_STOPS, t);
            let _ = writeln!(svg, ".h{step}{{fill:#{r:02x}{g:02x}{b:02x}}}");
        }
    }

    // Dark-mode overrides.
    svg.push_str("@media (prefers-color-scheme: dark){\n");
    svg.push_str("svg{--bg:#0d1117;--fg:#e6edf3;--muted:#8b949e;--grid:#262c36;--axis:#6e7681;--empty:#161b22;--bull:#3fb950;--bear:#f85149}\n");
    for i in 0..series_count {
        let (r, g, b) = series_rgb_dark(i);
        let _ = writeln!(
            svg,
            ".lines .m{i},.spark-lines .m{i}{{stroke:#{r:02x}{g:02x}{b:02x}}}.hover-pts .m{i},.scatter .m{i},.bars .m{i},.areas .m{i},.slices .m{i},.spark-dots .m{i},.legend rect.k{i}{{fill:#{r:02x}{g:02x}{b:02x}}}.bubbles .m{i},.boxplots .m{i}{{fill:#{r:02x}{g:02x}{b:02x};stroke:#{r:02x}{g:02x}{b:02x}}}"
        );
    }
    if include_heatmap_ramp {
        for (idx, &(r, g, b)) in HEATMAP_DARK_STOPS.iter().enumerate() {
            let _ = writeln!(svg, ".hm-s{idx}{{stop-color:#{r:02x}{g:02x}{b:02x}}}");
        }
        for step in 1..=HEATMAP_RAMP_STEPS {
            let t = (step - 1) as f64 / (HEATMAP_RAMP_STEPS - 1) as f64;
            let (r, g, b) = sample_ramp(&HEATMAP_DARK_STOPS, t);
            let _ = writeln!(svg, ".h{step}{{fill:#{r:02x}{g:02x}{b:02x}}}");
        }
    }
    svg.push_str("}\n</style>\n");
    let _ = writeln!(
        svg,
        "<rect class=\"bg\" width=\"{width}\" height=\"{height}\"/>"
    );
}

pub(super) fn write_heading(svg: &mut String, heading: &str, canvas_w: f64) {
    let max_cols = (((canvas_w - 2.0 * OUTER_PAD) / (15.0 * 0.62)).floor() as usize).max(8);
    let (display, _) = truncate_label(heading, max_cols);
    svg.push_str("<text class=\"heading\" x=\"");
    push_num(svg, canvas_w * 0.5);
    svg.push_str("\" y=\"24\">");
    push_xml_escaped(svg, &display);
    svg.push_str("</text>\n");
}

struct LegendItem {
    series_idx: usize,
    label: String,
    x: f64,
    y: f64,
}

pub(super) struct LegendLayout {
    items: Vec<LegendItem>,
    pub(super) height: f64,
}

pub(super) fn layout_legend(series_names: &[&str], canvas_w: f64, start_y: f64) -> LegendLayout {
    if series_names.is_empty() {
        return LegendLayout {
            items: Vec::new(),
            height: 0.0,
        };
    }

    let max_row_w = (canvas_w - 2.0 * OUTER_PAD).max(80.0);
    let max_item_label_px = (max_row_w - LEGEND_SWATCH - 8.0).clamp(40.0, 220.0);
    let max_item_cols = ((max_item_label_px / (11.0 * 0.62)).floor() as usize).max(6);
    let item_gap = 16.0;

    type LegendRowEntry = (usize, String, f64);
    let mut rows: Vec<(Vec<LegendRowEntry>, f64)> = Vec::new();
    let mut cur_row: Vec<LegendRowEntry> = Vec::new();
    let mut cur_w = 0.0_f64;

    for (idx, &name) in series_names.iter().enumerate() {
        let (label, _) = truncate_label(name, max_item_cols);
        let item_w = LEGEND_SWATCH + 6.0 + text_px(&label, 11.0);
        let next_w = if cur_row.is_empty() {
            item_w
        } else {
            cur_w + item_gap + item_w
        };
        if !cur_row.is_empty() && next_w > max_row_w {
            rows.push((std::mem::take(&mut cur_row), cur_w));
            cur_w = item_w;
        } else {
            cur_w = next_w;
        }
        cur_row.push((idx, label, item_w));
    }
    if !cur_row.is_empty() {
        rows.push((cur_row, cur_w));
    }

    let num_rows = rows.len();
    let mut items = Vec::with_capacity(series_names.len());
    for (row_idx, (row, row_w)) in rows.into_iter().enumerate() {
        let mut x = ((canvas_w - row_w) * 0.5).max(OUTER_PAD);
        let y = start_y + row_idx as f64 * LEGEND_ROW_HEIGHT;
        for (series_idx, label, item_w) in row {
            items.push(LegendItem {
                series_idx,
                label,
                x,
                y,
            });
            x += item_w + item_gap;
        }
    }

    LegendLayout {
        items,
        height: num_rows as f64 * LEGEND_ROW_HEIGHT + 8.0,
    }
}

pub(super) fn write_legend(svg: &mut String, legend: &LegendLayout) {
    if legend.items.is_empty() {
        return;
    }
    svg.push_str("<g class=\"legend\">\n");
    for item in &legend.items {
        let i = item.series_idx;
        let _ = write!(svg, "<rect class=\"k{i}\" x=\"");
        push_num(svg, item.x);
        svg.push_str("\" y=\"");
        push_num(svg, item.y - 9.0);
        svg.push_str("\" width=\"10\" height=\"10\"/>\n");
        let _ = write!(svg, "<text class=\"k{i}\" x=\"");
        push_num(svg, item.x + LEGEND_SWATCH + 6.0);
        svg.push_str("\" y=\"");
        push_num(svg, item.y);
        svg.push_str("\">");
        push_xml_escaped(svg, &item.label);
        svg.push_str("</text>\n");
    }
    svg.push_str("</g>\n");
}

pub(super) fn build_standard_x_axis(
    chart: &StandardChart,
    x_min: f64,
    x_max: f64,
    plot_w: f64,
) -> AxisTicks {
    let target_x = ((plot_w / 100.0).round() as usize).clamp(2, 12);
    match chart.x_kind {
        XAxisKind::Time { date_only } => time_ticks(x_min, x_max, target_x, date_only),
        XAxisKind::Numeric => numeric_ticks(x_min, x_max, target_x, false),
        XAxisKind::Category => {
            let n = chart.categories.len().max(1);
            let ticks = chart
                .categories
                .iter()
                .enumerate()
                .map(|(i, label)| Tick {
                    pos: i as f64,
                    label: label.clone(),
                })
                .collect();
            AxisTicks {
                min: -0.5,
                max: (n as f64) - 0.5,
                ticks,
            }
        }
    }
}

pub(super) fn write_horizontal_grid(
    svg: &mut String,
    y_axis: &AxisTicks,
    plot_left: f64,
    plot_top: f64,
    plot_w: f64,
    plot_h: f64,
) {
    let plot_bottom = plot_top + plot_h;
    svg.push_str("<g class=\"grid\">\n");
    for tick in &y_axis.ticks {
        let py = map_linear(tick.pos, y_axis.min, y_axis.max, plot_bottom, plot_top);
        svg.push_str("<line x1=\"");
        push_num(svg, plot_left);
        svg.push_str("\" y1=\"");
        push_num(svg, py);
        svg.push_str("\" x2=\"");
        push_num(svg, plot_left + plot_w);
        svg.push_str("\" y2=\"");
        push_num(svg, py);
        svg.push_str("\"/>\n");
    }
    svg.push_str("</g>\n");
}

pub(super) fn write_vertical_grid(
    svg: &mut String,
    x_axis: &AxisTicks,
    plot_left: f64,
    plot_top: f64,
    plot_w: f64,
    plot_h: f64,
) {
    let plot_bottom = plot_top + plot_h;
    svg.push_str("<g class=\"grid\">\n");
    for tick in &x_axis.ticks {
        let px = map_linear(
            tick.pos,
            x_axis.min,
            x_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        if px < plot_left - 0.5 || px > plot_left + plot_w + 0.5 {
            continue;
        }
        svg.push_str("<line x1=\"");
        push_num(svg, px);
        svg.push_str("\" y1=\"");
        push_num(svg, plot_top);
        svg.push_str("\" x2=\"");
        push_num(svg, px);
        svg.push_str("\" y2=\"");
        push_num(svg, plot_bottom);
        svg.push_str("\"/>\n");
    }
    svg.push_str("</g>\n");
}

#[allow(clippy::too_many_arguments)]
pub(super) fn write_cartesian_axes(
    svg: &mut String,
    x_axis: &AxisTicks,
    y_axis: &AxisTicks,
    plot_left: f64,
    plot_top: f64,
    plot_w: f64,
    plot_h: f64,
    canvas_h: f64,
    x_label: &str,
    y_label: &str,
) {
    let plot_bottom = plot_top + plot_h;
    svg.push_str("<g class=\"axes\">\n");
    svg.push_str("<line x1=\"");
    push_num(svg, plot_left);
    svg.push_str("\" y1=\"");
    push_num(svg, plot_top);
    svg.push_str("\" x2=\"");
    push_num(svg, plot_left);
    svg.push_str("\" y2=\"");
    push_num(svg, plot_bottom);
    svg.push_str("\"/>\n");
    svg.push_str("<line x1=\"");
    push_num(svg, plot_left);
    svg.push_str("\" y1=\"");
    push_num(svg, plot_bottom);
    svg.push_str("\" x2=\"");
    push_num(svg, plot_left + plot_w);
    svg.push_str("\" y2=\"");
    push_num(svg, plot_bottom);
    svg.push_str("\"/>\n");
    svg.push_str("</g>\n");

    write_y_tick_labels(svg, y_axis, plot_left, plot_top, plot_h);
    write_x_tick_labels(svg, x_axis, plot_left, plot_w, plot_bottom);

    if !x_label.is_empty() {
        svg.push_str("<text class=\"axis-label\" x=\"");
        push_num(svg, plot_left + plot_w * 0.5);
        svg.push_str("\" y=\"");
        push_num(svg, canvas_h - 6.0);
        svg.push_str("\">");
        push_xml_escaped(svg, x_label);
        svg.push_str("</text>\n");
    }
    if !y_label.is_empty() {
        let ly = plot_top + plot_h * 0.5;
        svg.push_str("<text class=\"axis-label\" transform=\"rotate(-90 14 ");
        push_num(svg, ly);
        svg.push_str(")\" x=\"14\" y=\"");
        push_num(svg, ly);
        svg.push_str("\">");
        push_xml_escaped(svg, y_label);
        svg.push_str("</text>\n");
    }
}

pub(super) fn write_y_tick_labels(
    svg: &mut String,
    y_axis: &AxisTicks,
    plot_left: f64,
    plot_top: f64,
    plot_h: f64,
) {
    let plot_bottom = plot_top + plot_h;
    svg.push_str("<g class=\"y-ticks\">\n");
    let mut last_y = f64::INFINITY;
    for tick in &y_axis.ticks {
        let py = map_linear(tick.pos, y_axis.min, y_axis.max, plot_bottom, plot_top);
        if py < plot_top - 1.0 || py > plot_bottom + 1.0 {
            continue;
        }
        if (last_y - py).abs() < 13.0 {
            continue;
        }
        last_y = py;
        svg.push_str("<line stroke=\"var(--axis)\" stroke-width=\"1\" x1=\"");
        push_num(svg, plot_left - 4.0);
        svg.push_str("\" y1=\"");
        push_num(svg, py);
        svg.push_str("\" x2=\"");
        push_num(svg, plot_left);
        svg.push_str("\" y2=\"");
        push_num(svg, py);
        svg.push_str("\"/>\n");
        svg.push_str("<text class=\"tick\" x=\"");
        push_num(svg, plot_left - 7.0);
        svg.push_str("\" y=\"");
        push_num(svg, py + 3.8);
        svg.push_str("\" text-anchor=\"end\">");
        push_xml_escaped(svg, &tick.label);
        svg.push_str("</text>\n");
    }
    svg.push_str("</g>\n");
}

pub(super) fn write_x_tick_labels(
    svg: &mut String,
    x_axis: &AxisTicks,
    plot_left: f64,
    plot_w: f64,
    plot_bottom: f64,
) {
    svg.push_str("<g class=\"x-ticks\">\n");
    let mut last_right = f64::NEG_INFINITY;
    for tick in &x_axis.ticks {
        let px = map_linear(
            tick.pos,
            x_axis.min,
            x_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        if px < plot_left - 1.0 || px > plot_left + plot_w + 1.0 {
            continue;
        }
        let (display, _) = truncate_label(&tick.label, 24);
        let half_w = text_px(&display, 11.0) * 0.5 + 6.0;
        if px - half_w < last_right {
            continue;
        }
        last_right = px + half_w;
        svg.push_str("<line stroke=\"var(--axis)\" stroke-width=\"1\" x1=\"");
        push_num(svg, px);
        svg.push_str("\" y1=\"");
        push_num(svg, plot_bottom);
        svg.push_str("\" x2=\"");
        push_num(svg, px);
        svg.push_str("\" y2=\"");
        push_num(svg, plot_bottom + 4.0);
        svg.push_str("\"/>\n");
        svg.push_str("<text class=\"tick\" x=\"");
        push_num(svg, px);
        svg.push_str("\" y=\"");
        push_num(svg, plot_bottom + 16.0);
        svg.push_str("\" text-anchor=\"middle\">");
        push_xml_escaped(svg, &display);
        svg.push_str("</text>\n");
    }
    svg.push_str("</g>\n");
}
