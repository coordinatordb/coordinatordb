/*!
 * SVG renderers for scatter and bubble charts.
 */

use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, MAX_AUTO_SVG_DIM, OUTER_PAD, build_standard_x_axis, layout_legend,
    render_empty_svg, write_cartesian_axes, write_heading, write_horizontal_grid, write_legend,
    write_svg_open, write_vertical_grid,
};
use super::primitives::{
    map_linear, max_tick_label_px, push_num, push_standard_tooltip, push_x_value, push_xml_escaped,
    text_px,
};
use crate::chart::model::{BubbleChart, ChartModel, StandardChart, XAxisKind};
use crate::chart::ticks::{format_value, numeric_ticks, time_ticks};

/* -------------------------------------------------------------------------- */
/* Scatter chart                                                              */
/* -------------------------------------------------------------------------- */

pub(super) fn render_scatter_chart(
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
/* Bubble chart                                                               */
/* -------------------------------------------------------------------------- */

pub(super) fn render_bubble_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &BubbleChart,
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
    let max_size = chart.size_bounds().map_or(0.0, |(_, max)| max);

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

    let top_m = OUTER_PAD + heading_h + legend_h + 12.0;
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

    let tentative_plot_w = (canvas_w as f64 - left_m - OUTER_PAD - 24.0).max(40.0);
    let target_x = ((tentative_plot_w / 100.0).round() as usize).clamp(2, 12);
    let x_axis = match chart.x_kind {
        XAxisKind::Time { date_only } => time_ticks(x_min, x_max, target_x, date_only),
        _ => numeric_ticks(x_min, x_max, target_x, false),
    };
    let right_tick_half = x_axis
        .ticks
        .last()
        .map_or(0.0, |t| text_px(&t.label, 11.0) * 0.5);
    let right_m = (right_tick_half + 12.0).clamp(
        OUTER_PAD + 16.0,
        (canvas_w as f64 * 0.25).max(OUTER_PAD + 16.0),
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
    write_vertical_grid(svg, &x_axis, plot_left, plot_top, plot_w, plot_h);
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

    // Draw larger bubbles first so smaller overlapping bubbles remain visible and hoverable.
    let mut bubbles: Vec<(usize, &str, f64, f64, f64)> = Vec::new();
    for (s_idx, series) in chart.series.iter().enumerate() {
        for p in &series.points {
            bubbles.push((s_idx, series.name.as_str(), p.x, p.y, p.size));
        }
    }
    bubbles.sort_by(|a, b| b.4.total_cmp(&a.4));

    const MIN_BUBBLE_R: f64 = 3.5;
    const MAX_BUBBLE_R: f64 = 24.0;
    let size_label = if chart.size_label.is_empty() {
        "size"
    } else {
        chart.size_label.as_str()
    };

    svg.push_str("<g class=\"bubbles\">\n");
    for (s_idx, series_name, x, y, size) in bubbles {
        let px = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
        let py = map_linear(y, y_axis.min, y_axis.max, plot_bottom, plot_top);
        let radius = if max_size > 0.0 && max_size.is_finite() && size.is_finite() {
            let norm = (size.max(0.0) / max_size).clamp(0.0, 1.0).sqrt();
            MIN_BUBBLE_R + norm * (MAX_BUBBLE_R - MIN_BUBBLE_R)
        } else {
            MIN_BUBBLE_R
        };

        let _ = write!(
            svg,
            "<circle class=\"m{s_idx}\" fill-opacity=\"0.55\" cx=\""
        );
        push_num(svg, px);
        svg.push_str("\" cy=\"");
        push_num(svg, py);
        svg.push_str("\" r=\"");
        push_num(svg, radius);
        svg.push_str("\"><title>");
        if !series_name.is_empty() {
            push_xml_escaped(svg, series_name);
            svg.push(' ');
        }
        svg.push('(');
        push_x_value(svg, chart.x_kind, &[], x);
        svg.push_str(", ");
        push_xml_escaped(svg, &format_value(y));
        svg.push_str(") ");
        push_xml_escaped(svg, size_label);
        svg.push('=');
        push_xml_escaped(svg, &format_value(size));
        svg.push_str("</title></circle>\n");
    }
    svg.push_str("</g>\n</svg>\n");
}
