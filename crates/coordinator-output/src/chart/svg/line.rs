/*!
 * SVG renderers for continuous XY series charts: line, area, step, and stacked area.
 */

use std::collections::HashMap;
use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, MAX_AUTO_SVG_DIM, OUTER_PAD, build_standard_x_axis, layout_legend,
    render_empty_svg, write_cartesian_axes, write_heading, write_horizontal_grid, write_legend,
    write_svg_open,
};
use super::primitives::{
    MAX_POLYLINE_POINTS, downsample_polyline, map_linear, max_tick_label_px, push_num,
    push_stacked_tooltip, push_standard_tooltip, push_xml_escaped, sample_indices, text_px,
};
use crate::chart::model::{ChartModel, StandardChart};
use crate::chart::ticks::{AxisTicks, numeric_ticks};

/** Maximum hover target circles emitted per line series so large SVGs stay responsive. */
const MAX_LINE_HOVER_TARGETS: usize = 500;

/* -------------------------------------------------------------------------- */
/* Line chart                                                                 */
/* -------------------------------------------------------------------------- */

pub(super) fn render_line_chart(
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
/* Area chart                                                                 */
/* -------------------------------------------------------------------------- */

pub(super) fn render_area_chart(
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
    let baseline_val = 0.0_f64.clamp(y_axis.min, y_axis.max);
    let baseline_y = map_linear(baseline_val, y_axis.min, y_axis.max, plot_bottom, plot_top);

    write_svg_open(svg, canvas_w, canvas_h, chart.series.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    write_horizontal_grid(svg, &y_axis, plot_left, plot_top, plot_w, plot_h);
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

    let sampled_series: Vec<Vec<(f64, f64)>> = chart
        .series
        .iter()
        .map(|series| {
            if series.points.len() < 2 {
                Vec::new()
            } else {
                downsample_polyline(
                    &series.points,
                    x_axis.min,
                    x_axis.max,
                    plot_left,
                    plot_w,
                    y_axis.min,
                    y_axis.max,
                    plot_bottom,
                    plot_top,
                )
            }
        })
        .collect();

    // Semi-transparent filled areas closed to the clamped zero baseline.
    svg.push_str("<g class=\"areas\">\n");
    for (s_idx, sampled) in sampled_series.iter().enumerate() {
        if sampled.len() < 2 {
            continue;
        }
        let first_x = sampled[0].0;
        let last_x = sampled[sampled.len() - 1].0;
        let _ = write!(
            svg,
            "<polygon class=\"m{s_idx}\" fill-opacity=\"0.24\" points=\""
        );
        push_num(svg, first_x);
        svg.push(',');
        push_num(svg, baseline_y);
        for &(px, py) in sampled {
            svg.push(' ');
            push_num(svg, px);
            svg.push(',');
            push_num(svg, py);
        }
        svg.push(' ');
        push_num(svg, last_x);
        svg.push(',');
        push_num(svg, baseline_y);
        svg.push_str("\"/>\n");
    }
    svg.push_str("</g>\n");

    // Crisp top stroke polylines.
    svg.push_str("<g class=\"lines\">\n");
    for (s_idx, sampled) in sampled_series.iter().enumerate() {
        if sampled.len() < 2 {
            continue;
        }
        let _ = write!(svg, "<polyline class=\"m{s_idx}\" fill=\"none\" points=\"");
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

    // Hover points with tooltips.
    write_standard_hover_points(
        svg, model, chart, &x_axis, &y_axis, plot_left, plot_top, plot_w, plot_h,
    );
    svg.push_str("</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* Step chart                                                                 */
/* -------------------------------------------------------------------------- */

pub(super) fn render_step_chart(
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

    // Stepped polylines emitting (x_i, y_i) -> (x_{i+1}, y_i) -> (x_{i+1}, y_{i+1}).
    svg.push_str("<g class=\"lines\">\n");
    for (s_idx, series) in chart.series.iter().enumerate() {
        if series.points.len() < 2 {
            continue;
        }
        let indices = sample_indices(series.points.len(), MAX_POLYLINE_POINTS / 2);
        if indices.len() < 2 {
            continue;
        }
        let _ = write!(svg, "<polyline class=\"m{s_idx}\" fill=\"none\" points=\"");
        let (x0, y0) = series.points[indices[0]];
        let px0 = map_linear(x0, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
        let mut prev_py = map_linear(y0, y_axis.min, y_axis.max, plot_bottom, plot_top);
        push_num(svg, px0);
        svg.push(',');
        push_num(svg, prev_py);
        for &idx in &indices[1..] {
            let (x, y) = series.points[idx];
            let px = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
            let py = map_linear(y, y_axis.min, y_axis.max, plot_bottom, plot_top);
            svg.push(' ');
            push_num(svg, px);
            svg.push(',');
            push_num(svg, prev_py);
            svg.push(' ');
            push_num(svg, px);
            svg.push(',');
            push_num(svg, py);
            prev_py = py;
        }
        svg.push_str("\"/>\n");
    }
    svg.push_str("</g>\n");

    write_standard_hover_points(
        svg, model, chart, &x_axis, &y_axis, plot_left, plot_top, plot_w, plot_h,
    );
    svg.push_str("</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* Stacked area chart                                                         */
/* -------------------------------------------------------------------------- */

pub(super) fn render_stacked_area_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    base_w: usize,
    base_h: usize,
) {
    // Build the union sorted X grid across all series.
    let mut x_grid: Vec<f64> = Vec::new();
    for series in &chart.series {
        for &(raw_x, _) in &series.points {
            if raw_x.is_finite() {
                x_grid.push(if raw_x == 0.0 { 0.0 } else { raw_x });
            }
        }
    }
    if x_grid.is_empty() {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    }
    x_grid.sort_by(f64::total_cmp);
    x_grid.dedup_by(|a, b| a.to_bits() == b.to_bits());

    let n_x = x_grid.len();
    let n_series = chart.series.len();
    let x_min = x_grid[0];
    let x_max = x_grid[n_x - 1];

    // Evaluate each series onto the union X grid (interpolating gaps inside each series's span).
    let mut series_vals: Vec<Vec<f64>> = Vec::with_capacity(n_series);
    for series in &chart.series {
        let mut by_x: HashMap<u64, f64> = HashMap::with_capacity(series.points.len());
        for &(raw_x, raw_y) in &series.points {
            if !raw_x.is_finite() || !raw_y.is_finite() {
                continue;
            }
            let x = if raw_x == 0.0 { 0.0 } else { raw_x };
            let y = raw_y.max(0.0);
            by_x.entry(x.to_bits())
                .and_modify(|sum| *sum += y)
                .or_insert(y);
        }
        let mut sorted_pts: Vec<(f64, f64)> = by_x
            .into_iter()
            .map(|(bits, y)| (f64::from_bits(bits), y))
            .collect();
        sorted_pts.sort_by(|a, b| a.0.total_cmp(&b.0));

        let mut evaluated = vec![0.0_f64; n_x];
        if !sorted_pts.is_empty() {
            let mut cursor = 0usize;
            for (gx_idx, &gx) in x_grid.iter().enumerate() {
                while cursor + 1 < sorted_pts.len() && sorted_pts[cursor + 1].0 < gx {
                    cursor += 1;
                }
                if sorted_pts[cursor].0.to_bits() == gx.to_bits() {
                    evaluated[gx_idx] = sorted_pts[cursor].1;
                } else if cursor + 1 < sorted_pts.len()
                    && sorted_pts[cursor + 1].0.to_bits() == gx.to_bits()
                {
                    evaluated[gx_idx] = sorted_pts[cursor + 1].1;
                } else if sorted_pts[cursor].0 < gx
                    && cursor + 1 < sorted_pts.len()
                    && gx < sorted_pts[cursor + 1].0
                {
                    let (x0, y0) = sorted_pts[cursor];
                    let (x1, y1) = sorted_pts[cursor + 1];
                    let t = (gx - x0) / (x1 - x0);
                    evaluated[gx_idx] = (y0 + (y1 - y0) * t).max(0.0);
                }
            }
        }
        series_vals.push(evaluated);
    }

    // Compute cumulative lower/upper edges per series across the union grid.
    let mut prev_cum: Vec<Vec<f64>> = Vec::with_capacity(n_series);
    let mut curr_cum: Vec<Vec<f64>> = Vec::with_capacity(n_series);
    let mut running = vec![0.0_f64; n_x];
    let mut max_y = 0.0_f64;
    for vals in &series_vals {
        let lower = running.clone();
        for i in 0..n_x {
            let next = running[i] + vals[i];
            running[i] = if next.is_finite() { next } else { running[i] };
            if running[i] > max_y {
                max_y = running[i];
            }
        }
        prev_cum.push(lower);
        curr_cum.push(running.clone());
    }
    let grand_totals = running;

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
    let y_axis = numeric_ticks(0.0, max_y, target_y_ticks, true);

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

    let poly_indices = sample_indices(n_x, MAX_POLYLINE_POINTS / 2);
    if poly_indices.len() >= 2 {
        // Closed cumulative bands from prev_y to curr_y.
        svg.push_str("<g class=\"areas\">\n");
        for (s_idx, series) in chart.series.iter().enumerate() {
            let _ = write!(
                svg,
                "<polygon class=\"m{s_idx}\" fill-opacity=\"0.72\" points=\""
            );
            for (k, &idx) in poly_indices.iter().enumerate() {
                if k > 0 {
                    svg.push(' ');
                }
                let px = map_linear(
                    x_grid[idx],
                    x_axis.min,
                    x_axis.max,
                    plot_left,
                    plot_left + plot_w,
                );
                let py = map_linear(
                    curr_cum[s_idx][idx],
                    y_axis.min,
                    y_axis.max,
                    plot_bottom,
                    plot_top,
                );
                push_num(svg, px);
                svg.push(',');
                push_num(svg, py);
            }
            for &idx in poly_indices.iter().rev() {
                let px = map_linear(
                    x_grid[idx],
                    x_axis.min,
                    x_axis.max,
                    plot_left,
                    plot_left + plot_w,
                );
                let py = map_linear(
                    prev_cum[s_idx][idx],
                    y_axis.min,
                    y_axis.max,
                    plot_bottom,
                    plot_top,
                );
                svg.push(' ');
                push_num(svg, px);
                svg.push(',');
                push_num(svg, py);
            }
            svg.push_str("\"><title>");
            push_xml_escaped(svg, &series.name);
            svg.push_str("</title></polygon>\n");
        }
        svg.push_str("</g>\n");

        // Crisp top polylines along each series's cumulative edge.
        svg.push_str("<g class=\"lines\">\n");
        for (s_idx, _) in chart.series.iter().enumerate() {
            let _ = write!(svg, "<polyline class=\"m{s_idx}\" fill=\"none\" points=\"");
            for (k, &idx) in poly_indices.iter().enumerate() {
                if k > 0 {
                    svg.push(' ');
                }
                let px = map_linear(
                    x_grid[idx],
                    x_axis.min,
                    x_axis.max,
                    plot_left,
                    plot_left + plot_w,
                );
                let py = map_linear(
                    curr_cum[s_idx][idx],
                    y_axis.min,
                    y_axis.max,
                    plot_bottom,
                    plot_top,
                );
                push_num(svg, px);
                svg.push(',');
                push_num(svg, py);
            }
            svg.push_str("\"/>\n");
        }
        svg.push_str("</g>\n");
    }

    // Hover markers with per-series and stacked total tooltips.
    let per_series_budget = if n_x.saturating_mul(n_series) <= 2_000 {
        MAX_LINE_HOVER_TARGETS
    } else {
        (2_000 / n_series.max(1)).clamp(20, MAX_LINE_HOVER_TARGETS)
    };
    let hover_indices = sample_indices(n_x, per_series_budget);
    let single_x = n_x == 1;

    svg.push_str("<g class=\"hover-pts\">\n");
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &idx in &hover_indices {
            let x = x_grid[idx];
            let val = series_vals[s_idx][idx];
            let total = grand_totals[idx];
            let px = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
            let py = map_linear(
                curr_cum[s_idx][idx],
                y_axis.min,
                y_axis.max,
                plot_bottom,
                plot_top,
            );
            let _ = write!(svg, "<circle class=\"m{s_idx}\"");
            if single_x {
                svg.push_str(" style=\"fill-opacity:1\" r=\"3.5\"");
            } else {
                svg.push_str(" r=\"4\"");
            }
            svg.push_str(" cx=\"");
            push_num(svg, px);
            svg.push_str("\" cy=\"");
            push_num(svg, py);
            svg.push_str("\"><title>");
            push_stacked_tooltip(svg, chart, series, x, val, total);
            svg.push_str("</title></circle>\n");
        }
    }
    svg.push_str("</g>\n</svg>\n");
}

#[allow(clippy::too_many_arguments)]
fn write_standard_hover_points(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    x_axis: &AxisTicks,
    y_axis: &AxisTicks,
    plot_left: f64,
    plot_top: f64,
    plot_w: f64,
    plot_h: f64,
) {
    let plot_bottom = plot_top + plot_h;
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
    svg.push_str("</g>\n");
}
