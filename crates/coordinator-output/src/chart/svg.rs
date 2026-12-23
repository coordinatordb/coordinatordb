/*!
 * Standalone SVG renderer for [`ChartModel`].
 *
 * Produces self-contained, zero-script SVG documents with embedded light and dark
 * theme stylesheets (`@media (prefers-color-scheme: dark)`), interactive series
 * classes (`m0`, `m1`, ... for marks and `k0`, `k1`, ... for legend entries), and
 * native `<title>` hover tooltips on every plotted element.
 */

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::Write;

use coordinator_fileformat::options::FormatOptions;
use coordinator_types::Result;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::model::{
    BinnedHeatmap, ChartContent, ChartModel, HeatmapChart, HeatmapYAxis, SeriesData, StandardChart,
    StandardKind, XAxisKind, resolve_svg_size,
};
use super::ticks::{
    AxisTicks, HeatmapAxisBins, Tick, format_time_value, format_value, numeric_ticks, time_ticks,
};

/** Outer padding around the SVG canvas edges in pixels. */
const OUTER_PAD: f64 = 16.0;
/** Space reserved at the top when a non-empty heading is rendered. */
const HEADING_HEIGHT: f64 = 28.0;
/** Height of one wrapped legend row in pixels. */
const LEGEND_ROW_HEIGHT: f64 = 18.0;
/** Legend color swatch side length in pixels. */
const LEGEND_SWATCH: f64 = 10.0;
/** Minimum readable vertical height per categorical heatmap row in pixels. */
const MIN_HEATMAP_CAT_ROW_H: f64 = 16.0;
/** Target square tile side length in pixels when `chart_heatmap_bins = 0`. */
const DEFAULT_HEATMAP_TILE_PX: f64 = 10.0;
/** Minimum vertical bar width in pixels before auto-expanding SVG width. */
const MIN_VERTICAL_BAR_W: f64 = 0.5;
/** Hard ceiling on auto-expanded SVG dimensions to prevent runaway allocations. */
const MAX_AUTO_SVG_DIM: usize = 32_768;
/** Maximum hover target circles emitted per line series so large SVGs stay responsive. */
const MAX_LINE_HOVER_TARGETS: usize = 500;
/** Maximum raw vertices per line polyline before pixel-column min/max decimation kicks in. */
const MAX_POLYLINE_POINTS: usize = 8_000;
/** Number of discrete tonal steps in the single-series heatmap sequential ramp. */
const HEATMAP_RAMP_STEPS: usize = 32;

/** Tuned 12-color categorical palette for light backgrounds. */
const LIGHT_PALETTE: [(u8, u8, u8); 12] = [
    (37, 99, 235),  // blue
    (234, 88, 12),  // orange
    (22, 163, 74),  // green
    (220, 38, 38),  // red
    (147, 51, 234), // purple
    (8, 145, 178),  // cyan
    (217, 119, 6),  // amber
    (219, 39, 119), // pink
    (79, 70, 229),  // indigo
    (101, 163, 13), // lime
    (13, 148, 136), // teal
    (180, 83, 9),   // ochre
];

/** Higher-luminance 12-color categorical palette for dark backgrounds. */
const DARK_PALETTE: [(u8, u8, u8); 12] = [
    (96, 165, 250),  // blue
    (251, 146, 60),  // orange
    (74, 222, 128),  // green
    (248, 113, 113), // red
    (192, 132, 252), // purple
    (34, 211, 238),  // cyan
    (251, 191, 36),  // amber
    (244, 114, 182), // pink
    (129, 140, 248), // indigo
    (163, 230, 53),  // lime
    (45, 212, 191),  // teal
    (245, 158, 11),  // ochre
];

/** Five-stop sequential ramp for single-series heatmaps on light backgrounds. */
const HEATMAP_LIGHT_STOPS: [(u8, u8, u8); 5] = [
    (198, 226, 255),
    (116, 185, 247),
    (43, 132, 229),
    (27, 79, 168),
    (14, 34, 92),
];

/** Five-stop sequential ramp for single-series heatmaps on dark backgrounds. */
const HEATMAP_DARK_STOPS: [(u8, u8, u8); 5] = [
    (24, 52, 92),
    (27, 94, 168),
    (14, 154, 214),
    (56, 207, 178),
    (250, 224, 83),
];

/**
 * Render `model` as a standalone SVG document to `out`.
 *
 * When `model` is `None` (or contains no plottable data), writes a minimal valid SVG
 * document using the configured dimensions and a centered `"No data"` message.
 *
 * # Returns
 *
 * `Ok(())` once the complete SVG document has been written to `out`.
 *
 * # Errors
 *
 * Propagates any I/O error returned by `out`.
 */
pub fn render_svg(
    model: Option<&ChartModel>,
    options: &FormatOptions,
    out: &mut dyn Write,
) -> Result<()> {
    let (base_w, base_h) = resolve_svg_size(options);
    let mut svg = String::with_capacity(4096);

    match model {
        None => {
            render_empty_svg(&mut svg, base_w, base_h, &options.chart_heading);
        }
        Some(chart_model) => match &chart_model.content {
            ChartContent::Standard(chart) => {
                if chart.series.is_empty() || chart.series.iter().all(|s| s.points.is_empty()) {
                    render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    match chart.kind {
                        StandardKind::Line => {
                            render_line_chart(&mut svg, chart_model, chart, base_w, base_h);
                        }
                        StandardKind::Bar => {
                            if chart.x_kind == XAxisKind::Category {
                                render_horizontal_bar_chart(
                                    &mut svg,
                                    chart_model,
                                    chart,
                                    base_w,
                                    base_h,
                                );
                            } else {
                                render_vertical_bar_chart(
                                    &mut svg,
                                    chart_model,
                                    chart,
                                    base_w,
                                    base_h,
                                );
                            }
                        }
                        StandardKind::Scatter => {
                            render_scatter_chart(&mut svg, chart_model, chart, base_w, base_h);
                        }
                    }
                }
            }
            ChartContent::Heatmap(heatmap) => {
                if heatmap.samples.is_empty() {
                    render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    render_heatmap_chart(&mut svg, chart_model, heatmap, options, base_w, base_h);
                }
            }
        },
    }

    out.write_all(svg.as_bytes())?;
    Ok(())
}

/* -------------------------------------------------------------------------- */
/* Empty state                                                                */
/* -------------------------------------------------------------------------- */

fn render_empty_svg(svg: &mut String, base_w: usize, base_h: usize, heading: &str) {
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
/* Line chart                                                                 */
/* -------------------------------------------------------------------------- */

fn render_line_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((x_min, x_max)) = chart.x_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };
    let Some((y_min, y_max)) = chart.y_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let series_names: Vec<&str> = chart.series.iter().map(|s| s.name.as_str()).collect();
    let canvas_w = base_w.max(160);
    let mut canvas_h = base_h.max(120);

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let legend = if model.show_legend {
        Some(layout_legend(
            &series_names,
            canvas_w as f64,
            OUTER_PAD + heading_h + 10.0,
        ))
    } else {
        None
    };
    let legend_h = legend.as_ref().map_or(0.0, |l| l.height);

    let top_m = OUTER_PAD + heading_h + legend_h + 8.0;
    let bottom_m = OUTER_PAD + 22.0 + if chart.x_label.is_empty() { 0.0 } else { 18.0 };

    // Ensure enough vertical room if a large legend wrapped across many rows.
    let min_canvas_h = (top_m + bottom_m + 140.0).ceil() as usize;
    if canvas_h < min_canvas_h {
        canvas_h = min_canvas_h.min(MAX_AUTO_SVG_DIM);
    }

    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let target_y_ticks = ((plot_h / 45.0).round() as usize).clamp(3, 10);
    let y_axis = numeric_ticks(y_min, y_max, target_y_ticks, false);

    let max_y_label_w = max_tick_label_px(&y_axis.ticks, 11.0);
    let y_label_pad = if chart.y_label.is_empty() { 0.0 } else { 18.0 };
    let left_m = (OUTER_PAD + y_label_pad + max_y_label_w + 10.0).min(canvas_w as f64 * 0.4);

    let tentative_plot_w = (canvas_w as f64 - left_m - OUTER_PAD - 16.0).max(40.0);
    let x_axis = build_standard_x_axis(chart, x_min, x_max, tentative_plot_w);
    let right_tick_half = x_axis
        .ticks
        .last()
        .map_or(0.0, |t| text_px(&t.label, 11.0) * 0.5);
    let right_m = (right_tick_half + 8.0).clamp(
        OUTER_PAD + 8.0,
        (canvas_w as f64 * 0.25).max(OUTER_PAD + 8.0),
    );

    let plot_left = left_m;
    let plot_top = top_m;
    let plot_w = (canvas_w as f64 - plot_left - right_m).max(20.0);
    let plot_bottom = plot_top + plot_h;

    write_svg_open(svg, canvas_w, canvas_h, chart.series.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    // Horizontal gridlines.
    write_horizontal_grid(svg, &y_axis, plot_left, plot_top, plot_w, plot_h);

    // Zero reference line when Y crosses zero.
    if y_axis.min < 0.0 && y_axis.max > 0.0 {
        let zy = map_linear(0.0, y_axis.min, y_axis.max, plot_bottom, plot_top);
        svg.push_str("<line class=\"zero-line\" x1=\"");
        push_num(svg, plot_left);
        svg.push_str("\" y1=\"");
        push_num(svg, zy);
        svg.push_str("\" x2=\"");
        push_num(svg, plot_left + plot_w);
        svg.push_str("\" y2=\"");
        push_num(svg, zy);
        svg.push_str("\"/>\n");
    }

    // Axes, ticks, and axis labels.
    write_cartesian_axes(
        svg,
        &x_axis,
        &y_axis,
        plot_left,
        plot_top,
        plot_w,
        plot_h,
        canvas_h as f64,
        &chart.x_label,
        &chart.y_label,
    );

    // Polylines.
    svg.push_str("<g class=\"lines\">\n");
    for (s_idx, series) in chart.series.iter().enumerate() {
        if series.points.len() < 2 {
            continue;
        }
        let sampled = downsample_polyline(
            &series.points,
            x_axis.min,
            x_axis.max,
            plot_left,
            plot_w,
            y_axis.min,
            y_axis.max,
            plot_bottom,
            plot_top,
        );
        if sampled.len() < 2 {
            continue;
        }
        let _ = write!(svg, "<polyline class=\"m{s_idx}\" points=\"");
        for (i, &(px, py)) in sampled.iter().enumerate() {
            if i > 0 {
                svg.push(' ');
            }
            push_num(svg, px);
            svg.push(',');
            push_num(svg, py);
        }
        svg.push_str("\"/>\n");
    }
    svg.push_str("</g>\n");

    // Hover markers (and visible dots for single-point series).
    let show_series_in_tip = model.show_legend || chart.series.len() > 1;
    let total_points: usize = chart.series.iter().map(|s| s.points.len()).sum();
    let per_series_budget = if total_points <= 2_000 {
        MAX_LINE_HOVER_TARGETS
    } else {
        (2_000 / chart.series.len().max(1)).clamp(20, MAX_LINE_HOVER_TARGETS)
    };

    svg.push_str("<g class=\"hover-pts\">\n");
    for (s_idx, series) in chart.series.iter().enumerate() {
        if series.points.is_empty() {
            continue;
        }
        let single_point = series.points.len() == 1;
        for &idx in &sample_indices(series.points.len(), per_series_budget) {
            let (x, y) = series.points[idx];
            let px = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
            let py = map_linear(y, y_axis.min, y_axis.max, plot_bottom, plot_top);
            let _ = write!(svg, "<circle class=\"m{s_idx}\"");
            if single_point {
                svg.push_str(" style=\"fill-opacity:1\" r=\"3.5\"");
            } else {
                svg.push_str(" r=\"4\"");
            }
            svg.push_str(" cx=\"");
            push_num(svg, px);
            svg.push_str("\" cy=\"");
            push_num(svg, py);
            svg.push_str("\"><title>");
            push_standard_tooltip(svg, chart, series, x, y, show_series_in_tip);
            svg.push_str("</title></circle>\n");
        }
    }
    svg.push_str("</g>\n</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* Horizontal bar chart (categorical X)                                       */
/* -------------------------------------------------------------------------- */

fn render_horizontal_bar_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((y_min, y_max)) = chart.y_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let n_cats = chart.categories.len().max(1);
    let n_series = chart.series.len().max(1);
    let series_names: Vec<&str> = chart.series.iter().map(|s| s.name.as_str()).collect();
    let canvas_w = base_w.max(180);

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let legend = if model.show_legend {
        Some(layout_legend(
            &series_names,
            canvas_w as f64,
            OUTER_PAD + heading_h + 10.0,
        ))
    } else {
        None
    };
    let legend_h = legend.as_ref().map_or(0.0, |l| l.height);

    let top_m = OUTER_PAD + heading_h + legend_h + 8.0;
    let bottom_m = OUTER_PAD + 22.0 + if chart.y_label.is_empty() { 0.0 } else { 18.0 };

    // Determine per-category row height and auto-expand canvas height when needed.
    let min_sub_bar_h = if n_series == 1 {
        20.0
    } else if n_series <= 4 {
        14.0
    } else if n_series <= 10 {
        10.0
    } else {
        8.0
    };
    let intra_gap = if n_series > 1 { 2.0 } else { 0.0 };
    let inter_gap = 10.0;
    let min_group_h =
        n_series as f64 * min_sub_bar_h + (n_series - 1) as f64 * intra_gap + inter_gap;
    let min_plot_h = n_cats as f64 * min_group_h;

    let mut canvas_h = base_h.max(120);
    let required_h = (top_m + min_plot_h + bottom_m).ceil() as usize;
    if required_h > canvas_h {
        canvas_h = required_h.min(MAX_AUTO_SVG_DIM);
    }

    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let group_h = plot_h / n_cats as f64;
    let max_sub_bar_h = if n_series == 1 { 34.0 } else { 22.0 };
    let actual_intra = if n_series > 1 && group_h > n_series as f64 * 4.0 {
        intra_gap
    } else {
        0.0
    };
    let bar_h =
        (((group_h - inter_gap.min(group_h * 0.25) - (n_series - 1) as f64 * actual_intra)
            / n_series as f64)
            .clamp(1.0, max_sub_bar_h))
        .min(group_h / n_series as f64);
    let bars_block_h = n_series as f64 * bar_h + (n_series - 1) as f64 * actual_intra;

    // Truncate very long category labels while preserving full names in tooltips.
    let max_cat_px = (canvas_w as f64 * 0.34).clamp(60.0, 220.0);
    let max_cat_cols = ((max_cat_px / (11.0 * 0.62)).floor() as usize).max(6);
    let truncated_cats: Vec<(String, bool)> = chart
        .categories
        .iter()
        .map(|c| truncate_label(c, max_cat_cols))
        .collect();
    let max_cat_label_w = truncated_cats
        .iter()
        .map(|(label, _)| text_px(label, 11.0))
        .fold(24.0_f64, f64::max);
    let cat_axis_title_pad = if chart.x_label.is_empty() { 0.0 } else { 18.0 };
    let left_m =
        (OUTER_PAD + cat_axis_title_pad + max_cat_label_w + 10.0).min(canvas_w as f64 * 0.45);

    // Measure longest formatted value label so bar-end labels fit cleanly on the right.
    let mut max_val_px = 24.0_f64;
    for series in &chart.series {
        for &(_, y) in &series.points {
            let w = text_px(&format_value(y), 11.0);
            if w > max_val_px {
                max_val_px = w;
            }
        }
    }
    let right_m = (OUTER_PAD + max_val_px + 10.0).min(canvas_w as f64 * 0.28);

    let plot_left = left_m;
    let plot_top = top_m;
    let plot_w = (canvas_w as f64 - plot_left - right_m).max(40.0);
    let plot_bottom = plot_top + plot_h;

    let target_x_ticks = ((plot_w / 90.0).round() as usize).clamp(3, 10);
    let val_axis = numeric_ticks(y_min, y_max, target_x_ticks, true);
    let zero_x = map_linear(
        0.0,
        val_axis.min,
        val_axis.max,
        plot_left,
        plot_left + plot_w,
    );

    // Build per-series lookup map: category_index -> value.
    let lookups: Vec<HashMap<usize, f64>> = chart
        .series
        .iter()
        .map(|series| {
            series
                .points
                .iter()
                .map(|&(x, y)| (x.round().max(0.0) as usize, y))
                .collect()
        })
        .collect();

    write_svg_open(svg, canvas_w, canvas_h, chart.series.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    // Vertical value gridlines.
    svg.push_str("<g class=\"grid\">\n");
    for tick in &val_axis.ticks {
        let px = map_linear(
            tick.pos,
            val_axis.min,
            val_axis.max,
            plot_left,
            plot_left + plot_w,
        );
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

    // Axes: bottom value axis + zero baseline.
    svg.push_str("<g class=\"axes\">\n");
    svg.push_str("<line x1=\"");
    push_num(svg, zero_x);
    svg.push_str("\" y1=\"");
    push_num(svg, plot_top);
    svg.push_str("\" x2=\"");
    push_num(svg, zero_x);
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

    // Bottom X value ticks.
    write_x_tick_labels(svg, &val_axis, plot_left, plot_w, plot_bottom);

    // Category labels on the left.
    svg.push_str("<g class=\"cat-labels\">\n");
    for (cat_idx, (display_label, was_truncated)) in truncated_cats.iter().enumerate() {
        let cy = plot_top + (cat_idx as f64 + 0.5) * group_h + 4.0;
        svg.push_str("<text class=\"cat-label\" x=\"");
        push_num(svg, plot_left - 8.0);
        svg.push_str("\" y=\"");
        push_num(svg, cy);
        svg.push_str("\" text-anchor=\"end\">");
        push_xml_escaped(svg, display_label);
        if *was_truncated {
            svg.push_str("<title>");
            push_xml_escaped(svg, &chart.categories[cat_idx]);
            svg.push_str("</title>");
        }
        svg.push_str("</text>\n");
    }
    svg.push_str("</g>\n");

    // Axis titles (for horizontal bars, x_label is the category axis on the left and y_label is the value axis at bottom).
    if !chart.y_label.is_empty() {
        svg.push_str("<text class=\"axis-label\" x=\"");
        push_num(svg, plot_left + plot_w * 0.5);
        svg.push_str("\" y=\"");
        push_num(svg, canvas_h as f64 - 6.0);
        svg.push_str("\">");
        push_xml_escaped(svg, &chart.y_label);
        svg.push_str("</text>\n");
    }
    if !chart.x_label.is_empty() {
        let ly = plot_top + plot_h * 0.5;
        svg.push_str("<text class=\"axis-label\" transform=\"rotate(-90 14 ");
        push_num(svg, ly);
        svg.push_str(")\" x=\"14\" y=\"");
        push_num(svg, ly);
        svg.push_str("\">");
        push_xml_escaped(svg, &chart.x_label);
        svg.push_str("</text>\n");
    }

    // Bars and bar value labels.
    let show_series_in_tip = model.show_legend || chart.series.len() > 1;
    let mut value_labels = String::with_capacity(n_cats * n_series * 48);

    svg.push_str("<g class=\"bars\">\n");
    for cat_idx in 0..chart.categories.len() {
        let band_top = plot_top + cat_idx as f64 * group_h + (group_h - bars_block_h) * 0.5;
        for (s_idx, series) in chart.series.iter().enumerate() {
            let Some(&val) = lookups[s_idx].get(&cat_idx) else {
                continue;
            };
            let by = band_top + s_idx as f64 * (bar_h + actual_intra);
            let x1 = map_linear(
                val,
                val_axis.min,
                val_axis.max,
                plot_left,
                plot_left + plot_w,
            );
            let rect_x = zero_x.min(x1);
            let rect_w = (x1 - zero_x).abs().max(if val == 0.0 { 0.5 } else { 1.0 });

            let _ = write!(svg, "<rect class=\"m{s_idx}\" x=\"");
            push_num(svg, rect_x);
            svg.push_str("\" y=\"");
            push_num(svg, by);
            svg.push_str("\" width=\"");
            push_num(svg, rect_w);
            svg.push_str("\" height=\"");
            push_num(svg, bar_h);
            svg.push_str("\"><title>");
            push_standard_tooltip(svg, chart, series, cat_idx as f64, val, show_series_in_tip);
            svg.push_str("</title></rect>\n");

            // Value label next to bar end (only when bar is tall enough to be legible).
            if bar_h >= 7.5 {
                let val_str = format_value(val);
                let val_w = text_px(&val_str, 11.0);
                let label_y = by + bar_h * 0.5 + 3.8;
                let (label_x, anchor) = if val >= 0.0 {
                    (rect_x + rect_w + 5.0, "start")
                } else if rect_x - val_w - 5.0 >= plot_left {
                    (rect_x - 5.0, "end")
                } else {
                    (zero_x + 5.0, "start")
                };
                let _ = write!(value_labels, "<text class=\"m{s_idx}\" x=\"");
                push_num(&mut value_labels, label_x);
                value_labels.push_str("\" y=\"");
                push_num(&mut value_labels, label_y);
                let _ = write!(value_labels, "\" text-anchor=\"{anchor}\">");
                push_xml_escaped(&mut value_labels, &val_str);
                value_labels.push_str("</text>\n");
            }
        }
    }
    svg.push_str("</g>\n");

    if !value_labels.is_empty() {
        svg.push_str("<g class=\"bar-vals\">\n");
        svg.push_str(&value_labels);
        svg.push_str("</g>\n");
    }

    svg.push_str("</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* Vertical bar chart (numeric or time X)                                     */
/* -------------------------------------------------------------------------- */

fn render_vertical_bar_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((x_min, x_max)) = chart.x_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };
    let Some((y_min, y_max)) = chart.y_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let n_series = chart.series.len().max(1);
    let series_names: Vec<&str> = chart.series.iter().map(|s| s.name.as_str()).collect();

    // Collect distinct sorted X positions to determine bar group pitch and width expansion.
    let mut unique_x: Vec<f64> = Vec::new();
    for series in &chart.series {
        for &(x, _) in &series.points {
            unique_x.push(if x == 0.0 { 0.0 } else { x });
        }
    }
    unique_x.sort_by(f64::total_cmp);
    unique_x.dedup_by(|a, b| (*a - *b).abs() <= 1e-12 * a.abs().max(b.abs()).max(1.0));

    let n_unique = unique_x.len().max(1);
    let slot_data = compute_bar_slot_data(&unique_x, chart.x_kind, x_min, x_max);
    let pad_x = slot_data * 0.6;
    let domain_min = x_min - pad_x;
    let domain_max = x_max + pad_x;
    let domain_span = (domain_max - domain_min).max(1e-12);

    // Estimate initial margins to check whether vertical bars would be thinner than 0.5px.
    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let mut canvas_w = base_w.max(160);
    let mut canvas_h = base_h.max(120);

    let y_axis_preview = numeric_ticks(y_min, y_max, 6, true);
    let max_y_label_w = max_tick_label_px(&y_axis_preview.ticks, 11.0);
    let y_label_pad = if chart.y_label.is_empty() { 0.0 } else { 18.0 };
    let est_left_m = OUTER_PAD + y_label_pad + max_y_label_w + 10.0;
    let est_right_m = OUTER_PAD + 16.0;
    let est_plot_w = (canvas_w as f64 - est_left_m - est_right_m).max(40.0);

    // Compute raw bar width using effective slot count so closely spaced groups expand cleanly.
    let effective_slots = (domain_span / slot_data).max(n_unique as f64);
    let raw_bar_w = (est_plot_w / effective_slots * 0.8) / n_series as f64;
    if raw_bar_w < MIN_VERTICAL_BAR_W {
        let needed_plot_w = (MIN_VERTICAL_BAR_W * n_series as f64 / 0.8) * effective_slots;
        let needed_w = (est_left_m + needed_plot_w + est_right_m).ceil() as usize;
        canvas_w = needed_w.clamp(canvas_w, MAX_AUTO_SVG_DIM);
    }

    let legend = if model.show_legend {
        Some(layout_legend(
            &series_names,
            canvas_w as f64,
            OUTER_PAD + heading_h + 10.0,
        ))
    } else {
        None
    };
    let legend_h = legend.as_ref().map_or(0.0, |l| l.height);

    let top_m = OUTER_PAD + heading_h + legend_h + 8.0;
    let bottom_m = OUTER_PAD + 22.0 + if chart.x_label.is_empty() { 0.0 } else { 18.0 };
    let min_canvas_h = (top_m + bottom_m + 140.0).ceil() as usize;
    if canvas_h < min_canvas_h {
        canvas_h = min_canvas_h.min(MAX_AUTO_SVG_DIM);
    }

    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let target_y_ticks = ((plot_h / 45.0).round() as usize).clamp(3, 10);
    let y_axis = numeric_ticks(y_min, y_max, target_y_ticks, true);

    let max_y_label_w = max_tick_label_px(&y_axis.ticks, 11.0);
    let left_m = (OUTER_PAD + y_label_pad + max_y_label_w + 10.0).min(canvas_w as f64 * 0.4);
    let tentative_plot_w = (canvas_w as f64 - left_m - OUTER_PAD - 16.0).max(40.0);

    let target_x_ticks = ((tentative_plot_w / 100.0).round() as usize).clamp(2, 12);
    let raw_x_ticks = match chart.x_kind {
        XAxisKind::Time { date_only } => time_ticks(x_min, x_max, target_x_ticks, date_only),
        XAxisKind::Numeric => numeric_ticks(x_min, x_max, target_x_ticks, false),
        XAxisKind::Category => unreachable!("category bars use horizontal layout"),
    };
    let x_axis = AxisTicks {
        min: domain_min,
        max: domain_max,
        ticks: raw_x_ticks
            .ticks
            .into_iter()
            .filter(|t| t.pos >= domain_min && t.pos <= domain_max)
            .collect(),
    };

    let right_tick_half = x_axis
        .ticks
        .last()
        .map_or(0.0, |t| text_px(&t.label, 11.0) * 0.5);
    let right_m = (right_tick_half + 8.0).clamp(
        OUTER_PAD + 8.0,
        (canvas_w as f64 * 0.25).max(OUTER_PAD + 8.0),
    );

    let plot_left = left_m;
    let plot_top = top_m;
    let plot_w = (canvas_w as f64 - plot_left - right_m).max(20.0);
    let plot_bottom = plot_top + plot_h;
    let zero_y = map_linear(0.0, y_axis.min, y_axis.max, plot_bottom, plot_top);

    let slot_px = (slot_data / domain_span) * plot_w;
    let max_group_px = (48.0 * n_series as f64).min(plot_w * 0.6);
    let min_group_px = MIN_VERTICAL_BAR_W * n_series as f64;
    let group_px = (slot_px * 0.8).clamp(min_group_px, max_group_px.max(min_group_px));
    let bar_w = (group_px / n_series as f64).max(MIN_VERTICAL_BAR_W);

    write_svg_open(svg, canvas_w, canvas_h, chart.series.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    write_horizontal_grid(svg, &y_axis, plot_left, plot_top, plot_w, plot_h);
    write_cartesian_axes(
        svg,
        &x_axis,
        &y_axis,
        plot_left,
        plot_top,
        plot_w,
        plot_h,
        canvas_h as f64,
        &chart.x_label,
        &chart.y_label,
    );

    if y_axis.min < 0.0 {
        svg.push_str("<line class=\"zero-line\" x1=\"");
        push_num(svg, plot_left);
        svg.push_str("\" y1=\"");
        push_num(svg, zero_y);
        svg.push_str("\" x2=\"");
        push_num(svg, plot_left + plot_w);
        svg.push_str("\" y2=\"");
        push_num(svg, zero_y);
        svg.push_str("\"/>\n");
    }

    let show_series_in_tip = model.show_legend || chart.series.len() > 1;
    svg.push_str("<g class=\"bars\">\n");
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(x, y) in &series.points {
            let cx = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
            let bx = cx - group_px * 0.5 + s_idx as f64 * bar_w;
            let py = map_linear(y, y_axis.min, y_axis.max, plot_bottom, plot_top);
            let rect_y = py.min(zero_y);
            let rect_h = (py - zero_y).abs().max(if y == 0.0 { 0.5 } else { 1.0 });

            let _ = write!(svg, "<rect class=\"m{s_idx}\" x=\"");
            push_num(svg, bx);
            svg.push_str("\" y=\"");
            push_num(svg, rect_y);
            svg.push_str("\" width=\"");
            push_num(svg, bar_w);
            svg.push_str("\" height=\"");
            push_num(svg, rect_h);
            svg.push_str("\"><title>");
            push_standard_tooltip(svg, chart, series, x, y, show_series_in_tip);
            svg.push_str("</title></rect>\n");
        }
    }
    svg.push_str("</g>\n</svg>\n");
}

/**
 * Estimate the data-space width of one bar group slot from sorted unique X coordinates.
 */
fn compute_bar_slot_data(unique_x: &[f64], x_kind: XAxisKind, x_min: f64, x_max: f64) -> f64 {
    if unique_x.len() <= 1 || (x_max - x_min).abs() <= f64::EPSILON * x_max.abs().max(1.0) {
        return match x_kind {
            XAxisKind::Time { date_only: true } => 86_400.0,
            XAxisKind::Time { date_only: false } => 60.0,
            _ => 1.0,
        };
    }

    let mut min_gap = f64::INFINITY;
    for pair in unique_x.windows(2) {
        let gap = pair[1] - pair[0];
        if gap > 0.0 && gap < min_gap {
            min_gap = gap;
        }
    }
    let avg_gap = (x_max - x_min) / (unique_x.len() - 1) as f64;
    if min_gap.is_finite()
        && min_gap > 0.0
        && (x_max - x_min) / min_gap <= unique_x.len() as f64 * 4.0
    {
        min_gap
    } else {
        avg_gap.max(1e-12)
    }
}

/* -------------------------------------------------------------------------- */
/* Scatter chart                                                              */
/* -------------------------------------------------------------------------- */

fn render_scatter_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((x_min, x_max)) = chart.x_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };
    let Some((y_min, y_max)) = chart.y_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let series_names: Vec<&str> = chart.series.iter().map(|s| s.name.as_str()).collect();
    let canvas_w = base_w.max(160);
    let mut canvas_h = base_h.max(120);

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let legend = if model.show_legend {
        Some(layout_legend(
            &series_names,
            canvas_w as f64,
            OUTER_PAD + heading_h + 10.0,
        ))
    } else {
        None
    };
    let legend_h = legend.as_ref().map_or(0.0, |l| l.height);

    let top_m = OUTER_PAD + heading_h + legend_h + 8.0;
    let bottom_m = OUTER_PAD + 22.0 + if chart.x_label.is_empty() { 0.0 } else { 18.0 };
    let min_canvas_h = (top_m + bottom_m + 140.0).ceil() as usize;
    if canvas_h < min_canvas_h {
        canvas_h = min_canvas_h.min(MAX_AUTO_SVG_DIM);
    }

    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let target_y_ticks = ((plot_h / 45.0).round() as usize).clamp(3, 10);
    let y_axis = numeric_ticks(y_min, y_max, target_y_ticks, false);

    let max_y_label_w = max_tick_label_px(&y_axis.ticks, 11.0);
    let y_label_pad = if chart.y_label.is_empty() { 0.0 } else { 18.0 };
    let left_m = (OUTER_PAD + y_label_pad + max_y_label_w + 10.0).min(canvas_w as f64 * 0.4);

    let tentative_plot_w = (canvas_w as f64 - left_m - OUTER_PAD - 16.0).max(40.0);
    let x_axis = build_standard_x_axis(chart, x_min, x_max, tentative_plot_w);
    let right_tick_half = x_axis
        .ticks
        .last()
        .map_or(0.0, |t| text_px(&t.label, 11.0) * 0.5);
    let right_m = (right_tick_half + 8.0).clamp(
        OUTER_PAD + 8.0,
        (canvas_w as f64 * 0.25).max(OUTER_PAD + 8.0),
    );

    let plot_left = left_m;
    let plot_top = top_m;
    let plot_w = (canvas_w as f64 - plot_left - right_m).max(20.0);
    let plot_bottom = plot_top + plot_h;

    write_svg_open(svg, canvas_w, canvas_h, chart.series.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    write_horizontal_grid(svg, &y_axis, plot_left, plot_top, plot_w, plot_h);
    if chart.x_kind != XAxisKind::Category {
        write_vertical_grid(svg, &x_axis, plot_left, plot_top, plot_w, plot_h);
    }
    write_cartesian_axes(
        svg,
        &x_axis,
        &y_axis,
        plot_left,
        plot_top,
        plot_w,
        plot_h,
        canvas_h as f64,
        &chart.x_label,
        &chart.y_label,
    );

    let total_points: usize = chart.series.iter().map(|s| s.points.len()).sum();
    let radius = if total_points <= 500 {
        3.5
    } else if total_points <= 5_000 {
        2.5
    } else {
        2.0
    };
    let show_series_in_tip = model.show_legend || chart.series.len() > 1;

    svg.push_str("<g class=\"scatter\">\n");
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(x, y) in &series.points {
            let px = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
            let py = map_linear(y, y_axis.min, y_axis.max, plot_bottom, plot_top);
            let _ = write!(svg, "<circle class=\"m{s_idx}\" cx=\"");
            push_num(svg, px);
            svg.push_str("\" cy=\"");
            push_num(svg, py);
            svg.push_str("\" r=\"");
            push_num(svg, radius);
            svg.push_str("\"><title>");
            push_standard_tooltip(svg, chart, series, x, y, show_series_in_tip);
            svg.push_str("</title></circle>\n");
        }
    }
    svg.push_str("</g>\n</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* Heatmap chart                                                              */
/* -------------------------------------------------------------------------- */

fn render_heatmap_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &HeatmapChart,
    options: &FormatOptions,
    base_w: usize,
    base_h: usize,
) {
    let multi_series = chart.series_names.len() > 1;
    let series_names: Vec<&str> = chart.series_names.iter().map(String::as_str).collect();
    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };

    let mut canvas_w = base_w.max(180);
    let mut canvas_h = base_h.max(120);

    // Pre-estimate Y-axis left margin.
    let (y_title, left_m, cat_labels) = compute_heatmap_left_margin(chart, canvas_w as f64);
    let right_m = OUTER_PAD + 16.0;

    // For single-series heatmaps, ensure canvas width accommodates the color key bar.
    let key_bar_w = 140.0;
    let key_label_w = if chart.value_label.is_empty() {
        0.0
    } else {
        text_px(&chart.value_label, 11.0) + 10.0
    };
    if !multi_series {
        // Estimate maximum possible width needed for `value_label  0 [gradient] <max>`.
        let min_key_w = key_label_w + 18.0 + key_bar_w + 64.0 + 2.0 * OUTER_PAD;
        if (canvas_w as f64) < min_key_w {
            canvas_w = (min_key_w.ceil() as usize).min(MAX_AUTO_SVG_DIM);
        }
    }

    let legend = if multi_series || model.show_legend {
        Some(layout_legend(
            &series_names,
            canvas_w as f64,
            OUTER_PAD + heading_h + 10.0,
        ))
    } else {
        None
    };
    let legend_h = legend.as_ref().map_or(0.0, |l| l.height);
    let color_key_h = if multi_series { 0.0 } else { 24.0 };

    let top_m = OUTER_PAD + heading_h + legend_h + color_key_h + 8.0;
    let bottom_m = OUTER_PAD + 22.0 + if chart.x_label.is_empty() { 0.0 } else { 18.0 };

    // Auto-expand height for categorical Y heatmaps so every row is readable.
    if let HeatmapYAxis::Category { categories, .. } = &chart.y_axis {
        let min_plot_h = categories.len().max(1) as f64 * MIN_HEATMAP_CAT_ROW_H;
        let needed_h = (top_m + min_plot_h + bottom_m).ceil() as usize;
        if needed_h > canvas_h {
            canvas_h = needed_h.min(MAX_AUTO_SVG_DIM);
        }
    } else if !matches!(chart.y_axis, HeatmapYAxis::SingleStripe) {
        let min_canvas_h = (top_m + bottom_m + 140.0).ceil() as usize;
        if canvas_h < min_canvas_h {
            canvas_h = min_canvas_h.min(MAX_AUTO_SVG_DIM);
        }
    }

    let tentative_plot_w = (canvas_w as f64 - left_m - right_m).max(40.0);
    let tentative_plot_h = (canvas_h as f64 - top_m - bottom_m).max(24.0);

    // Determine bin counts: explicit `chart_heatmap_bins` along X, or ~10px square tiles.
    let max_x_bins = if options.chart_heatmap_bins > 0 {
        usize::try_from(options.chart_heatmap_bins)
            .unwrap_or(2_000)
            .clamp(1, 2_000)
    } else {
        ((tentative_plot_w / DEFAULT_HEATMAP_TILE_PX).floor() as usize).clamp(1, 2_000)
    };

    let max_y_bins = match &chart.y_axis {
        HeatmapYAxis::SingleStripe => 1,
        HeatmapYAxis::Category { categories, .. } => categories.len().max(1),
        HeatmapYAxis::Numeric { .. } => {
            let target_tile_px = if options.chart_heatmap_bins > 0 {
                (tentative_plot_w / max_x_bins as f64).clamp(4.0, 40.0)
            } else {
                DEFAULT_HEATMAP_TILE_PX
            };
            ((tentative_plot_h / target_tile_px).floor() as usize).clamp(1, 2_000)
        }
    };

    let binned = chart.bin(max_x_bins, max_y_bins);

    // Re-check color key width with the actual formatted maximum cell total.
    let max_label_str = format_value(binned.max_cell_total);
    let mut legend = legend;
    if !multi_series {
        let exact_key_w = key_label_w
            + text_px("0", 11.0)
            + 8.0
            + key_bar_w
            + 8.0
            + text_px(&max_label_str, 11.0)
            + 2.0 * OUTER_PAD;
        if (canvas_w as f64) < exact_key_w {
            canvas_w = (exact_key_w.ceil() as usize).min(MAX_AUTO_SVG_DIM);
            if legend.is_some() {
                legend = Some(layout_legend(
                    &series_names,
                    canvas_w as f64,
                    OUTER_PAD + heading_h + 10.0,
                ));
            }
        }
    }

    // Refine left margin if numeric Y ticks are wider than the initial estimate.
    let y_ticks_opt = match (&chart.y_axis, &binned.y_bins) {
        (
            HeatmapYAxis::Numeric {
                is_time, date_only, ..
            },
            Some(ybins),
        ) => {
            let target_y = ((tentative_plot_h / 45.0).round() as usize).clamp(2, 10);
            Some(ybins.ticks(target_y, *is_time, *date_only))
        }
        _ => None,
    };

    let final_left_m = if let Some(ref y_ticks) = y_ticks_opt {
        let max_w = max_tick_label_px(y_ticks, 11.0);
        let title_pad = if y_title.is_empty() { 0.0 } else { 18.0 };
        (OUTER_PAD + title_pad + max_w + 10.0).min(canvas_w as f64 * 0.4)
    } else {
        left_m
    };

    let (x_is_time, x_date_only) = match chart.x_kind {
        XAxisKind::Time { date_only } => (true, date_only),
        _ => (false, false),
    };
    let avail_plot_w = (canvas_w as f64 - final_left_m - right_m).max(40.0);
    let target_x = ((avail_plot_w / 100.0).round() as usize).clamp(2, 12);
    let x_ticks = binned.x_bins.ticks(target_x, x_is_time, x_date_only);
    let right_tick_half = x_ticks
        .last()
        .map_or(0.0, |t| text_px(&t.label, 11.0) * 0.5);
    let final_right_m =
        (right_tick_half + 8.0).clamp(right_m, (canvas_w as f64 * 0.25).max(right_m));

    let plot_left = final_left_m;
    let plot_w = (canvas_w as f64 - plot_left - final_right_m).max(20.0);

    let avail_plot_h = (canvas_h as f64 - top_m - bottom_m).max(24.0);
    let (plot_top, plot_h) = if matches!(chart.y_axis, HeatmapYAxis::SingleStripe) {
        let stripe_h = avail_plot_h.clamp(24.0, 64.0);
        let extra = (avail_plot_h - stripe_h) * 0.5;
        (top_m + extra, stripe_h)
    } else {
        (top_m, avail_plot_h)
    };
    let plot_bottom = plot_top + plot_h;

    let style_series_count = if multi_series || model.show_legend {
        chart.series_names.len()
    } else {
        0
    };
    write_svg_open(svg, canvas_w, canvas_h, style_series_count, !multi_series);

    if !multi_series {
        write_heatmap_gradient_defs(svg);
    }

    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    // Color key bar above the plot for single-series heatmaps.
    if !multi_series {
        let key_y = OUTER_PAD + heading_h + legend_h + 6.0;
        write_heatmap_color_key(
            svg,
            plot_left,
            plot_w,
            canvas_w as f64,
            key_y,
            key_bar_w,
            &chart.value_label,
            &max_label_str,
        );
    }

    // Empty plot backdrop.
    svg.push_str("<rect class=\"hm-empty\" x=\"");
    push_num(svg, plot_left);
    svg.push_str("\" y=\"");
    push_num(svg, plot_top);
    svg.push_str("\" width=\"");
    push_num(svg, plot_w);
    svg.push_str("\" height=\"");
    push_num(svg, plot_h);
    svg.push_str("\"/>\n");

    // Tiles.
    let tile_w = plot_w / binned.x_count.max(1) as f64;
    let tile_h = plot_h / binned.y_count.max(1) as f64;
    let numeric_y = matches!(chart.y_axis, HeatmapYAxis::Numeric { .. });

    svg.push_str("<g class=\"tiles\">\n");
    for yb in 0..binned.y_count {
        let row_idx = if numeric_y {
            binned.y_count - 1 - yb
        } else {
            yb
        };
        let y1 = plot_top + row_idx as f64 * tile_h;
        let y2 = plot_top + (row_idx + 1) as f64 * tile_h;
        let rh = (y2 - y1).max(0.5);

        for xb in 0..binned.x_count {
            let total = binned.cell_total(xb, yb);
            if total <= 0.0 {
                continue;
            }
            let x1 = plot_left + xb as f64 * tile_w;
            let x2 = plot_left + (xb + 1) as f64 * tile_w;
            let rw = (x2 - x1).max(0.5);

            if !multi_series {
                let ratio = if binned.max_cell_total > 0.0 {
                    (total / binned.max_cell_total).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                let level = ((ratio * (HEATMAP_RAMP_STEPS - 1) as f64).round() as usize)
                    .min(HEATMAP_RAMP_STEPS - 1)
                    + 1;
                let _ = write!(svg, "<rect class=\"h{level}\" x=\"");
                push_num(svg, x1);
                svg.push_str("\" y=\"");
                push_num(svg, y1);
                svg.push_str("\" width=\"");
                push_num(svg, rw);
                svg.push_str("\" height=\"");
                push_num(svg, rh);
                svg.push_str("\">");
            } else {
                let (r, g, b) = mix_tile_rgb(&binned, xb, yb, total);
                let ratio = if binned.max_cell_total > 0.0 {
                    (total / binned.max_cell_total).clamp(0.0, 1.0)
                } else {
                    0.0
                };
                let opacity = 0.18 + 0.82 * ratio;
                svg.push_str("<rect x=\"");
                push_num(svg, x1);
                svg.push_str("\" y=\"");
                push_num(svg, y1);
                svg.push_str("\" width=\"");
                push_num(svg, rw);
                svg.push_str("\" height=\"");
                push_num(svg, rh);
                let _ = write!(svg, "\" fill=\"#{r:02x}{g:02x}{b:02x}\" fill-opacity=\"");
                push_num(svg, opacity);
                svg.push_str("\">");
            }

            svg.push_str("<title>");
            push_heatmap_tooltip(svg, chart, &binned, xb, yb, total, x_is_time, x_date_only);
            svg.push_str("</title></rect>\n");
        }
    }
    svg.push_str("</g>\n");

    // Plot border frame.
    svg.push_str("<rect class=\"hm-frame\" x=\"");
    push_num(svg, plot_left);
    svg.push_str("\" y=\"");
    push_num(svg, plot_top);
    svg.push_str("\" width=\"");
    push_num(svg, plot_w);
    svg.push_str("\" height=\"");
    push_num(svg, plot_h);
    svg.push_str("\"/>\n");

    // X ticks.
    let x_axis = AxisTicks {
        min: binned.x_bins.min,
        max: binned.x_bins.max,
        ticks: x_ticks,
    };
    write_x_tick_labels(svg, &x_axis, plot_left, plot_w, plot_bottom);

    // Y ticks or category row labels.
    match (&chart.y_axis, &binned.y_bins, &y_ticks_opt) {
        (HeatmapYAxis::SingleStripe, _, _) => {}
        (HeatmapYAxis::Category { categories, .. }, _, _) => {
            svg.push_str("<g class=\"cat-labels\">\n");
            for (row_idx, (display_label, was_truncated)) in cat_labels.iter().enumerate() {
                let cy = plot_top + (row_idx as f64 + 0.5) * tile_h + 3.8;
                svg.push_str("<text class=\"cat-label\" x=\"");
                push_num(svg, plot_left - 8.0);
                svg.push_str("\" y=\"");
                push_num(svg, cy);
                svg.push_str("\" text-anchor=\"end\">");
                push_xml_escaped(svg, display_label);
                if *was_truncated && row_idx < categories.len() {
                    svg.push_str("<title>");
                    push_xml_escaped(svg, &categories[row_idx]);
                    svg.push_str("</title>");
                }
                svg.push_str("</text>\n");
            }
            svg.push_str("</g>\n");
        }
        (HeatmapYAxis::Numeric { .. }, Some(ybins), Some(y_ticks)) => {
            let y_axis = AxisTicks {
                min: ybins.min,
                max: ybins.max,
                ticks: y_ticks.clone(),
            };
            write_y_tick_labels(svg, &y_axis, plot_left, plot_top, plot_h);
        }
        _ => {}
    }

    // Axis titles.
    if !chart.x_label.is_empty() {
        svg.push_str("<text class=\"axis-label\" x=\"");
        push_num(svg, plot_left + plot_w * 0.5);
        svg.push_str("\" y=\"");
        push_num(svg, plot_bottom + 36.0);
        svg.push_str("\">");
        push_xml_escaped(svg, &chart.x_label);
        svg.push_str("</text>\n");
    }
    if !y_title.is_empty() {
        let ly = plot_top + plot_h * 0.5;
        svg.push_str("<text class=\"axis-label\" transform=\"rotate(-90 14 ");
        push_num(svg, ly);
        svg.push_str(")\" x=\"14\" y=\"");
        push_num(svg, ly);
        svg.push_str("\">");
        push_xml_escaped(svg, y_title);
        svg.push_str("</text>\n");
    }

    svg.push_str("</svg>\n");
}

fn compute_heatmap_left_margin(
    chart: &HeatmapChart,
    canvas_w: f64,
) -> (&str, f64, Vec<(String, bool)>) {
    match &chart.y_axis {
        HeatmapYAxis::SingleStripe => ("", OUTER_PAD + 8.0, Vec::new()),
        HeatmapYAxis::Numeric { label, .. } => {
            let title_pad = if label.is_empty() { 0.0 } else { 18.0 };
            (label.as_str(), OUTER_PAD + title_pad + 56.0, Vec::new())
        }
        HeatmapYAxis::Category { label, categories } => {
            let max_cat_px = (canvas_w * 0.34).clamp(60.0, 220.0);
            let max_cat_cols = ((max_cat_px / (11.0 * 0.62)).floor() as usize).max(6);
            let truncated: Vec<(String, bool)> = categories
                .iter()
                .map(|c| truncate_label(c, max_cat_cols))
                .collect();
            let max_w = truncated
                .iter()
                .map(|(s, _)| text_px(s, 11.0))
                .fold(24.0_f64, f64::max);
            let title_pad = if label.is_empty() { 0.0 } else { 18.0 };
            let margin = (OUTER_PAD + title_pad + max_w + 10.0).min(canvas_w * 0.45);
            (label.as_str(), margin, truncated)
        }
    }
}

fn write_heatmap_gradient_defs(svg: &mut String) {
    svg.push_str(
        "<defs>\n<linearGradient id=\"hm-grad\" x1=\"0%\" y1=\"0%\" x2=\"100%\" y2=\"0%\">\n",
    );
    let offsets = ["0%", "25%", "50%", "75%", "100%"];
    for (idx, (&offset, &(r, g, b))) in offsets.iter().zip(HEATMAP_LIGHT_STOPS.iter()).enumerate() {
        let _ = writeln!(
            svg,
            "<stop offset=\"{offset}\" stop-color=\"#{r:02x}{g:02x}{b:02x}\" class=\"hm-s{idx}\"/>"
        );
    }
    svg.push_str("</linearGradient>\n</defs>\n");
}

#[allow(clippy::too_many_arguments)]
fn write_heatmap_color_key(
    svg: &mut String,
    plot_left: f64,
    plot_w: f64,
    canvas_w: f64,
    y: f64,
    bar_w: f64,
    value_label: &str,
    max_label: &str,
) {
    let label_w = if value_label.is_empty() {
        0.0
    } else {
        text_px(value_label, 11.0) + 10.0
    };
    let zero_w = text_px("0", 11.0);
    let max_w = text_px(max_label, 11.0);
    let total_w = label_w + zero_w + 6.0 + bar_w + 6.0 + max_w;

    // Right-align over the plot when it fits, otherwise center across the canvas.
    let start_x = if plot_left + plot_w - total_w >= OUTER_PAD {
        plot_left + plot_w - total_w
    } else {
        ((canvas_w - total_w) * 0.5).max(OUTER_PAD)
    };

    svg.push_str("<g class=\"hm-key\">\n");
    let mut cursor = start_x;
    if !value_label.is_empty() {
        svg.push_str("<text class=\"tick\" x=\"");
        push_num(svg, cursor);
        svg.push_str("\" y=\"");
        push_num(svg, y + 9.0);
        svg.push_str("\">");
        push_xml_escaped(svg, value_label);
        svg.push_str("</text>\n");
        cursor += label_w;
    }

    svg.push_str("<text class=\"tick\" x=\"");
    push_num(svg, cursor);
    svg.push_str("\" y=\"");
    push_num(svg, y + 9.0);
    svg.push_str("\">0</text>\n");
    cursor += zero_w + 6.0;

    svg.push_str("<rect x=\"");
    push_num(svg, cursor);
    svg.push_str("\" y=\"");
    push_num(svg, y);
    svg.push_str("\" width=\"");
    push_num(svg, bar_w);
    svg.push_str("\" height=\"10\" rx=\"2\" fill=\"url(#hm-grad)\" stroke=\"var(--axis)\" stroke-width=\"0.5\"/>\n");
    cursor += bar_w + 6.0;

    svg.push_str("<text class=\"tick\" x=\"");
    push_num(svg, cursor);
    svg.push_str("\" y=\"");
    push_num(svg, y + 9.0);
    svg.push_str("\">");
    push_xml_escaped(svg, max_label);
    svg.push_str("</text>\n</g>\n");
}

/** Mix series RGB colors proportionally by each series's linear share in `(xb, yb)`. */
fn mix_tile_rgb(binned: &BinnedHeatmap, xb: usize, yb: usize, total: f64) -> (u8, u8, u8) {
    if total <= 0.0 {
        return series_rgb_light(0);
    }
    let mut r_acc = 0.0_f64;
    let mut g_acc = 0.0_f64;
    let mut b_acc = 0.0_f64;
    for s_idx in 0..binned.series_count {
        let w = binned.cell(xb, yb, s_idx);
        if w <= 0.0 {
            continue;
        }
        let share = w / total;
        let (r, g, b) = series_rgb_light(s_idx);
        r_acc += share * r as f64;
        g_acc += share * g as f64;
        b_acc += share * b as f64;
    }
    (
        r_acc.round().clamp(0.0, 255.0) as u8,
        g_acc.round().clamp(0.0, 255.0) as u8,
        b_acc.round().clamp(0.0, 255.0) as u8,
    )
}

#[allow(clippy::too_many_arguments)]
fn push_heatmap_tooltip(
    svg: &mut String,
    chart: &HeatmapChart,
    binned: &BinnedHeatmap,
    xb: usize,
    yb: usize,
    total: f64,
    x_is_time: bool,
    x_date_only: bool,
) {
    let x_desc = format_heatmap_bin_coord(&binned.x_bins, xb, x_is_time, x_date_only);
    push_xml_escaped(svg, &x_desc);

    match (&chart.y_axis, &binned.y_bins) {
        (HeatmapYAxis::SingleStripe, _) => {}
        (HeatmapYAxis::Category { categories, .. }, _) => {
            if let Some(cat) = categories.get(yb) {
                svg.push_str(", ");
                push_xml_escaped(svg, cat);
            }
        }
        (
            HeatmapYAxis::Numeric {
                is_time, date_only, ..
            },
            Some(ybins),
        ) => {
            let y_desc = format_heatmap_bin_coord(ybins, yb, *is_time, *date_only);
            svg.push_str(", ");
            push_xml_escaped(svg, &y_desc);
        }
        _ => {}
    }

    if binned.series_count <= 1 {
        svg.push_str(": ");
        if !chart.value_label.is_empty() {
            push_xml_escaped(svg, &chart.value_label);
            svg.push_str(" = ");
        }
        push_xml_escaped(svg, &format_value(total));
    } else {
        svg.push_str(" — ");
        let mut non_zero = 0usize;
        for s_idx in 0..binned.series_count {
            let v = binned.cell(xb, yb, s_idx);
            if v <= 0.0 {
                continue;
            }
            if non_zero > 0 {
                svg.push_str(", ");
            }
            let name = chart.series_names.get(s_idx).map_or("", String::as_str);
            push_xml_escaped(svg, name);
            svg.push_str(": ");
            push_xml_escaped(svg, &format_value(v));
            non_zero += 1;
        }
        if non_zero > 1 {
            svg.push_str(" (total: ");
            push_xml_escaped(svg, &format_value(total));
            svg.push(')');
        }
    }
}

fn format_heatmap_bin_coord(
    bins: &HeatmapAxisBins,
    idx: usize,
    is_time: bool,
    is_date_only: bool,
) -> String {
    let fmt = |v: f64| {
        if is_time {
            format_time_value(v, is_date_only)
        } else {
            format_value(v)
        }
    };
    if bins.equal_spacing {
        let center = bins.min + (idx as f64 + 0.5) * bins.step;
        fmt(center)
    } else {
        let lo = bins.min + idx as f64 * bins.step;
        let hi = lo + bins.step;
        format!("{}–{}", fmt(lo), fmt(hi))
    }
}

/* -------------------------------------------------------------------------- */
/* SVG preamble, stylesheet, heading, legend, axes, gridlines                 */
/* -------------------------------------------------------------------------- */

fn write_svg_open(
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
    svg.push_str("svg{--bg:#ffffff;--fg:#1f2328;--muted:#59636e;--grid:#e5e8ec;--axis:#8c959f;--empty:#f3f5f7;font-family:-apple-system,BlinkMacSystemFont,\"Segoe UI\",Roboto,Helvetica,Arial,sans-serif;font-size:12px;background:var(--bg);color:var(--fg)}\n");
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
    svg.push_str(".hover-pts circle{fill-opacity:0;stroke-opacity:0;cursor:pointer}\n");
    svg.push_str(".hover-pts circle:hover{fill-opacity:0.95;stroke:var(--bg);stroke-width:1.5;stroke-opacity:1}\n");
    svg.push_str(".scatter circle{fill-opacity:0.85;stroke:var(--bg);stroke-width:0.75}\n");
    svg.push_str(".bars rect{shape-rendering:crispEdges}\n");
    svg.push_str(".bar-vals text{font-size:11px;fill:var(--muted)}\n");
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
            ".lines .m{i}{{stroke:#{r:02x}{g:02x}{b:02x}}}.hover-pts .m{i},.scatter .m{i},.bars .m{i},.legend rect.k{i}{{fill:#{r:02x}{g:02x}{b:02x}}}"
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
    svg.push_str("svg{--bg:#0d1117;--fg:#e6edf3;--muted:#8b949e;--grid:#262c36;--axis:#6e7681;--empty:#161b22}\n");
    for i in 0..series_count {
        let (r, g, b) = series_rgb_dark(i);
        let _ = writeln!(
            svg,
            ".lines .m{i}{{stroke:#{r:02x}{g:02x}{b:02x}}}.hover-pts .m{i},.scatter .m{i},.bars .m{i},.legend rect.k{i}{{fill:#{r:02x}{g:02x}{b:02x}}}"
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

fn write_heading(svg: &mut String, heading: &str, canvas_w: f64) {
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

struct LegendLayout {
    items: Vec<LegendItem>,
    height: f64,
}

fn layout_legend(series_names: &[&str], canvas_w: f64, start_y: f64) -> LegendLayout {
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

fn write_legend(svg: &mut String, legend: &LegendLayout) {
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

fn build_standard_x_axis(chart: &StandardChart, x_min: f64, x_max: f64, plot_w: f64) -> AxisTicks {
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

fn write_horizontal_grid(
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

fn write_vertical_grid(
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
fn write_cartesian_axes(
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

fn write_y_tick_labels(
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

fn write_x_tick_labels(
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

/* -------------------------------------------------------------------------- */
/* Tooltip, downsampling, color, coordinate & XML helpers                     */
/* -------------------------------------------------------------------------- */

fn push_standard_tooltip(
    svg: &mut String,
    chart: &StandardChart,
    series: &SeriesData,
    x: f64,
    y: f64,
    include_series: bool,
) {
    if include_series {
        push_xml_escaped(svg, &series.name);
        svg.push_str(" (");
        push_standard_x_value(svg, chart, x);
        svg.push_str("): ");
    } else {
        push_standard_x_value(svg, chart, x);
        svg.push_str(": ");
    }
    push_xml_escaped(svg, &format_value(y));
}

fn push_standard_x_value(svg: &mut String, chart: &StandardChart, x: f64) {
    match chart.x_kind {
        XAxisKind::Category => {
            let idx = x.round().max(0.0) as usize;
            if let Some(cat) = chart.categories.get(idx) {
                push_xml_escaped(svg, cat);
            } else {
                push_xml_escaped(svg, &format_value(x));
            }
        }
        XAxisKind::Time { date_only } => {
            push_xml_escaped(svg, &format_time_value(x, date_only));
        }
        XAxisKind::Numeric => {
            push_xml_escaped(svg, &format_value(x));
        }
    }
}

/**
 * Map a line series into screen coordinates, applying pixel-column min/max decimation
 * when the point count exceeds [`MAX_POLYLINE_POINTS`].
 */
#[allow(clippy::too_many_arguments)]
fn downsample_polyline(
    points: &[(f64, f64)],
    x_min: f64,
    x_max: f64,
    plot_left: f64,
    plot_w: f64,
    y_min: f64,
    y_max: f64,
    plot_bottom: f64,
    plot_top: f64,
) -> Vec<(f64, f64)> {
    let plot_right = plot_left + plot_w;
    if points.len() <= MAX_POLYLINE_POINTS {
        return points
            .iter()
            .map(|&(x, y)| {
                (
                    map_linear(x, x_min, x_max, plot_left, plot_right),
                    map_linear(y, y_min, y_max, plot_bottom, plot_top),
                )
            })
            .collect();
    }

    let buckets = (plot_w.ceil() as usize).clamp(64, MAX_POLYLINE_POINTS / 2);
    let mut out = Vec::with_capacity(buckets * 2);
    let n = points.len();
    for b in 0..buckets {
        let start = b * n / buckets;
        let end = ((b + 1) * n / buckets).clamp(start + 1, n);
        let mut min_y = f64::INFINITY;
        let mut max_y = f64::NEG_INFINITY;
        let mut min_idx = start;
        let mut max_idx = start;
        for (offset, &(_, y)) in points[start..end].iter().enumerate() {
            let idx = start + offset;
            if y < min_y {
                min_y = y;
                min_idx = idx;
            }
            if y > max_y {
                max_y = y;
                max_idx = idx;
            }
        }
        let (first_idx, second_idx) = if min_idx <= max_idx {
            (min_idx, max_idx)
        } else {
            (max_idx, min_idx)
        };
        let (x1, y1) = points[first_idx];
        out.push((
            map_linear(x1, x_min, x_max, plot_left, plot_right),
            map_linear(y1, y_min, y_max, plot_bottom, plot_top),
        ));
        if second_idx != first_idx {
            let (x2, y2) = points[second_idx];
            out.push((
                map_linear(x2, x_min, x_max, plot_left, plot_right),
                map_linear(y2, y_min, y_max, plot_bottom, plot_top),
            ));
        }
    }
    out
}

/** Pick at most `max_count` evenly spaced indices in `0..len`, always including endpoints. */
fn sample_indices(len: usize, max_count: usize) -> Vec<usize> {
    if len == 0 {
        return Vec::new();
    }
    let cap = max_count.max(1);
    if len <= cap {
        return (0..len).collect();
    }
    if cap == 1 {
        return vec![0];
    }
    let mut out = Vec::with_capacity(cap);
    for i in 0..cap {
        let idx = i * (len - 1) / (cap - 1);
        if out.last().copied() != Some(idx) {
            out.push(idx);
        }
    }
    out
}

fn map_linear(v: f64, lo: f64, hi: f64, out_lo: f64, out_hi: f64) -> f64 {
    let span = hi - lo;
    if !v.is_finite()
        || !span.is_finite()
        || span.abs() <= f64::EPSILON * hi.abs().max(lo.abs()).max(1.0)
    {
        return (out_lo + out_hi) * 0.5;
    }
    let t = (v - lo) / span;
    out_lo + t * (out_hi - out_lo)
}

fn series_rgb_light(idx: usize) -> (u8, u8, u8) {
    if idx < LIGHT_PALETTE.len() {
        LIGHT_PALETTE[idx]
    } else {
        let hue = (idx as f64 * 137.508) % 360.0;
        hsl_to_rgb(hue, 0.72, 0.46)
    }
}

fn series_rgb_dark(idx: usize) -> (u8, u8, u8) {
    if idx < DARK_PALETTE.len() {
        DARK_PALETTE[idx]
    } else {
        let hue = (idx as f64 * 137.508) % 360.0;
        hsl_to_rgb(hue, 0.80, 0.66)
    }
}

fn hsl_to_rgb(hue_deg: f64, sat: f64, light: f64) -> (u8, u8, u8) {
    let h = hue_deg.rem_euclid(360.0) / 60.0;
    let c = (1.0 - (2.0 * light - 1.0).abs()) * sat;
    let x = c * (1.0 - (h % 2.0 - 1.0).abs());
    let (r1, g1, b1) = match h as u32 {
        0 => (c, x, 0.0),
        1 => (x, c, 0.0),
        2 => (0.0, c, x),
        3 => (0.0, x, c),
        4 => (x, 0.0, c),
        _ => (c, 0.0, x),
    };
    let m = light - c * 0.5;
    (
        ((r1 + m) * 255.0).round().clamp(0.0, 255.0) as u8,
        ((g1 + m) * 255.0).round().clamp(0.0, 255.0) as u8,
        ((b1 + m) * 255.0).round().clamp(0.0, 255.0) as u8,
    )
}

fn sample_ramp(stops: &[(u8, u8, u8); 5], t: f64) -> (u8, u8, u8) {
    let clamped = t.clamp(0.0, 1.0);
    let scaled = clamped * (stops.len() - 1) as f64;
    let lo = (scaled.floor() as usize).min(stops.len() - 1);
    let hi = (lo + 1).min(stops.len() - 1);
    let frac = scaled - lo as f64;
    let (r0, g0, b0) = stops[lo];
    let (r1, g1, b1) = stops[hi];
    let lerp = |a: u8, b: u8| -> u8 {
        (a as f64 + (b as f64 - a as f64) * frac)
            .round()
            .clamp(0.0, 255.0) as u8
    };
    (lerp(r0, r1), lerp(g0, g1), lerp(b0, b1))
}

fn text_px(s: &str, font_size: f64) -> f64 {
    UnicodeWidthStr::width(s) as f64 * font_size * 0.62
}

fn max_tick_label_px(ticks: &[Tick], font_size: f64) -> f64 {
    ticks
        .iter()
        .map(|t| text_px(&t.label, font_size))
        .fold(16.0_f64, f64::max)
}

fn truncate_label(s: &str, max_cols: usize) -> (String, bool) {
    if UnicodeWidthStr::width(s) <= max_cols {
        return (s.to_owned(), false);
    }
    let budget = max_cols.saturating_sub(1);
    let mut out = String::new();
    let mut cols = 0usize;
    for ch in s.chars() {
        let w = ch.width().unwrap_or(0);
        if cols + w > budget {
            break;
        }
        out.push(ch);
        cols += w;
    }
    out.push('…');
    (out, true)
}

/** Format a finite coordinate to at most 2 decimal places without trailing zeros. */
fn push_num(out: &mut String, v: f64) {
    if !v.is_finite() || v.abs() < 0.005 {
        out.push('0');
        return;
    }
    let rounded = (v * 100.0).round() / 100.0;
    if (rounded - rounded.round()).abs() < 1e-6 && rounded.abs() < 1e15 {
        let _ = write!(out, "{}", rounded.round() as i64);
        return;
    }
    let start = out.len();
    let _ = write!(out, "{rounded:.2}");
    while out.len() > start && out.ends_with('0') {
        out.pop();
    }
    if out.len() > start && out.ends_with('.') {
        out.pop();
    }
    if &out[start..] == "-0" {
        out.truncate(start);
        out.push('0');
    }
}

/** Escape XML special characters and strip illegal XML 1.0 control characters. */
fn push_xml_escaped(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c if (c as u32) < 0x20 && c != '\t' && c != '\n' && c != '\r' => out.push(' '),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chart::model::{HeatmapSample, HeatmapYVal};

    fn render_to_string(model: Option<&ChartModel>, options: &FormatOptions) -> String {
        let mut out = Vec::new();
        render_svg(model, options, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn none_model_produces_minimal_valid_svg() {
        let svg = render_to_string(None, &FormatOptions::default());
        assert!(svg.starts_with("<svg xmlns=\"http://www.w3.org/2000/svg\""));
        assert!(svg.contains("viewBox=\"0 0 800 400\""));
        assert!(svg.contains("prefers-color-scheme: dark"));
        assert!(svg.contains("No data"));
        assert!(!svg.contains("<script"));
        assert!(svg.trim_end().ends_with("</svg>"));
    }

    #[test]
    fn line_chart_emits_series_classes_tooltips_and_escapes_xml() {
        let model = ChartModel {
            heading: "Sales <Q1 & Q2>".to_owned(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Line,
                x_kind: XAxisKind::Numeric,
                x_label: "day".to_owned(),
                y_label: "rev".to_owned(),
                categories: Vec::new(),
                series: vec![
                    SeriesData {
                        name: "A&B".to_owned(),
                        points: vec![(1.0, 10.0), (2.0, 20.0), (3.0, 15.0)],
                    },
                    SeriesData {
                        name: "<script>alert(1)</script>".to_owned(),
                        points: vec![(1.0, 5.0), (2.0, 12.0), (3.0, 18.0)],
                    },
                ],
            }),
        };

        let svg = render_to_string(Some(&model), &FormatOptions::default());
        assert!(!svg.contains("<script>"));
        assert!(svg.contains("Sales &lt;Q1 &amp; Q2&gt;"));
        assert!(svg.contains("A&amp;B"));
        assert!(svg.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(svg.contains("<polyline class=\"m0\""));
        assert!(svg.contains("<polyline class=\"m1\""));
        assert!(svg.contains("<rect class=\"k0\""));
        assert!(svg.contains("<text class=\"k0\""));
        assert!(svg.contains("<rect class=\"k1\""));
        assert!(svg.contains("<text class=\"k1\""));
        assert!(svg.contains("<title>A&amp;B (2): 20</title>"));
    }

    #[test]
    fn horizontal_bar_chart_auto_expands_height_and_handles_negatives() {
        let categories: Vec<String> = (0..40).map(|i| format!("cat_{i}")).collect();
        let points: Vec<(f64, f64)> = (0..40)
            .map(|i| {
                (
                    i as f64,
                    if i % 2 == 0 {
                        (i + 1) as f64
                    } else {
                        -((i + 1) as f64)
                    },
                )
            })
            .collect();
        let model = ChartModel {
            heading: String::new(),
            show_legend: false,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Bar,
                x_kind: XAxisKind::Category,
                x_label: "cat".to_owned(),
                y_label: "val".to_owned(),
                categories,
                series: vec![SeriesData {
                    name: "val".to_owned(),
                    points,
                }],
            }),
        };

        let svg = render_to_string(Some(&model), &FormatOptions::default());
        assert!(svg.contains("<rect class=\"m0\""));
        assert!(svg.contains("<g class=\"bar-vals\">"));
        assert!(svg.contains("<text class=\"m0\""));
        assert!(svg.contains("<title>cat_0: 1</title>"));
        assert!(svg.contains("<title>cat_1: -2</title>"));
        // 40 categories * 30px exceeds default 400px height.
        assert!(!svg.contains("height=\"400\""));
    }

    #[test]
    fn vertical_bar_chart_auto_expands_width_for_dense_multi_series() {
        let series: Vec<SeriesData> = (0..10)
            .map(|s| SeriesData {
                name: format!("s{s}"),
                points: (0..200).map(|x| (x as f64, (s + 1) as f64)).collect(),
            })
            .collect();
        let model = ChartModel {
            heading: String::new(),
            show_legend: true,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Bar,
                x_kind: XAxisKind::Numeric,
                x_label: "x".to_owned(),
                y_label: "y".to_owned(),
                categories: Vec::new(),
                series,
            }),
        };

        let svg = render_to_string(Some(&model), &FormatOptions::default());
        assert!(svg.contains("<rect class=\"m0\""));
        assert!(svg.contains("<rect class=\"m9\""));
        // 200 * 10 bars * 0.5px / 0.8 = 1250px plot width > default 800px canvas width.
        assert!(!svg.contains("width=\"800\""));
    }

    #[test]
    fn scatter_and_edge_cases_render_without_panicking() {
        let constant_single = ChartModel {
            heading: "Edge".to_owned(),
            show_legend: false,
            content: ChartContent::Standard(StandardChart {
                kind: StandardKind::Scatter,
                x_kind: XAxisKind::Numeric,
                x_label: "x".to_owned(),
                y_label: "y".to_owned(),
                categories: Vec::new(),
                series: vec![SeriesData {
                    name: "y".to_owned(),
                    points: vec![(0.0, 0.0)],
                }],
            }),
        };
        let svg = render_to_string(Some(&constant_single), &FormatOptions::default());
        assert!(svg.contains("<circle class=\"m0\""));
        assert!(svg.contains("<title>0: 0</title>"));
        assert!(!svg.contains("NaN"));
    }

    #[test]
    fn single_and_multi_series_heatmaps_render_gradient_and_rgb_mixing() {
        let single = ChartModel {
            heading: "Density".to_owned(),
            show_legend: false,
            content: ChartContent::Heatmap(HeatmapChart {
                x_kind: XAxisKind::Numeric,
                x_label: "hour".to_owned(),
                y_axis: HeatmapYAxis::Category {
                    label: "region".to_owned(),
                    categories: vec!["us".to_owned(), "eu".to_owned()],
                },
                value_label: "count".to_owned(),
                series_names: vec!["count".to_owned()],
                samples: vec![
                    HeatmapSample {
                        x: 0.0,
                        y: HeatmapYVal::Category(0),
                        series_idx: 0,
                        weight: 5.0,
                    },
                    HeatmapSample {
                        x: 1.0,
                        y: HeatmapYVal::Category(1),
                        series_idx: 0,
                        weight: 10.0,
                    },
                ],
            }),
        };
        let opts = FormatOptions {
            chart_heatmap_bins: 10,
            ..FormatOptions::default()
        };
        let svg_single = render_to_string(Some(&single), &opts);
        assert!(svg_single.contains("<linearGradient id=\"hm-grad\""));
        assert!(svg_single.contains(">0</text>"));
        assert!(svg_single.contains(">10</text>"));
        assert!(svg_single.contains("<title>0, us: count = 5</title>"));

        let multi = ChartModel {
            heading: "Mixed".to_owned(),
            show_legend: true,
            content: ChartContent::Heatmap(HeatmapChart {
                x_kind: XAxisKind::Numeric,
                x_label: "x".to_owned(),
                y_axis: HeatmapYAxis::SingleStripe,
                value_label: String::new(),
                series_names: vec!["alpha".to_owned(), "beta".to_owned()],
                samples: vec![
                    HeatmapSample {
                        x: 1.0,
                        y: HeatmapYVal::None,
                        series_idx: 0,
                        weight: 4.0,
                    },
                    HeatmapSample {
                        x: 1.0,
                        y: HeatmapYVal::None,
                        series_idx: 1,
                        weight: 4.0,
                    },
                ],
            }),
        };
        let svg_multi = render_to_string(Some(&multi), &opts);
        assert!(!svg_multi.contains("<linearGradient"));
        assert!(svg_multi.contains("<rect class=\"k0\""));
        assert!(svg_multi.contains("<text class=\"k1\""));
        assert!(svg_multi.contains("alpha: 4, beta: 4 (total: 8)"));
    }
}
