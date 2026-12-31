/*!
 * SVG renderers for grouped and stacked bar charts (horizontal and vertical).
 */

use std::collections::HashMap;
use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, MAX_AUTO_SVG_DIM, OUTER_PAD, layout_legend, render_empty_svg,
    write_cartesian_axes, write_heading, write_horizontal_grid, write_legend, write_svg_open,
    write_x_tick_labels,
};
use super::primitives::{
    compute_bar_slot_data, map_linear, max_tick_label_px, push_num, push_stacked_tooltip,
    push_standard_tooltip, push_xml_escaped, text_px, truncate_label,
};
use crate::chart::model::{ChartModel, StandardChart, XAxisKind};
use crate::chart::ticks::{AxisTicks, format_value, numeric_ticks, time_ticks};

/** Minimum vertical bar width in pixels before auto-expanding SVG width. */
const MIN_VERTICAL_BAR_W: f64 = 0.5;

/* -------------------------------------------------------------------------- */
/* Horizontal bar chart (categorical X)                                       */
/* -------------------------------------------------------------------------- */

pub(super) fn render_horizontal_bar_chart(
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

pub(super) fn render_vertical_bar_chart(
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

/* -------------------------------------------------------------------------- */
/* Stacked horizontal bar chart (categorical X)                               */
/* -------------------------------------------------------------------------- */

pub(super) fn render_stacked_horizontal_bar_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &StandardChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((_, max_total)) = chart.stacked_y_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let n_cats = chart.categories.len().max(1);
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

    let min_bar_h = 20.0;
    let inter_gap = 10.0;
    let min_group_h = min_bar_h + inter_gap;
    let min_plot_h = n_cats as f64 * min_group_h;

    let mut canvas_h = base_h.max(120);
    let required_h = (top_m + min_plot_h + bottom_m).ceil() as usize;
    if required_h > canvas_h {
        canvas_h = required_h.min(MAX_AUTO_SVG_DIM);
    }

    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let group_h = plot_h / n_cats as f64;
    let bar_h = (group_h - inter_gap.min(group_h * 0.25))
        .clamp(1.0, 34.0)
        .min(group_h);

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

    // Aggregate non-negative values per (series, category) and total per category.
    let mut lookups: Vec<HashMap<usize, f64>> = Vec::with_capacity(chart.series.len());
    let mut cat_totals = vec![0.0_f64; chart.categories.len()];
    for series in &chart.series {
        let mut map: HashMap<usize, f64> = HashMap::new();
        for &(x, y) in &series.points {
            if !x.is_finite() || !y.is_finite() {
                continue;
            }
            let idx = x.round().max(0.0) as usize;
            let val = y.max(0.0);
            map.entry(idx).and_modify(|sum| *sum += val).or_insert(val);
            if idx < cat_totals.len() {
                cat_totals[idx] += val;
            }
        }
        lookups.push(map);
    }

    let mut max_val_px = 24.0_f64;
    for &total in &cat_totals {
        let w = text_px(&format_value(total), 11.0);
        if w > max_val_px {
            max_val_px = w;
        }
    }
    let right_m = (OUTER_PAD + max_val_px + 10.0).min(canvas_w as f64 * 0.28);

    let plot_left = left_m;
    let plot_top = top_m;
    let plot_w = (canvas_w as f64 - plot_left - right_m).max(40.0);
    let plot_bottom = plot_top + plot_h;

    let target_x_ticks = ((plot_w / 90.0).round() as usize).clamp(3, 10);
    let actual_max = cat_totals.iter().copied().fold(max_total, f64::max);
    let val_axis = numeric_ticks(0.0, actual_max, target_x_ticks, true);

    write_svg_open(svg, canvas_w, canvas_h, chart.series.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }
    if let Some(ref leg) = legend {
        write_legend(svg, leg);
    }

    // Vertical gridlines.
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

    // Axes.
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

    write_x_tick_labels(svg, &val_axis, plot_left, plot_w, plot_bottom);

    // Category labels.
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

    // Stacked bar segments + total labels.
    let mut value_labels = String::with_capacity(n_cats * 48);
    svg.push_str("<g class=\"bars\">\n");
    for (cat_idx, &total) in cat_totals.iter().enumerate() {
        let by = plot_top + cat_idx as f64 * group_h + (group_h - bar_h) * 0.5;
        let mut acc = 0.0_f64;
        for (s_idx, series) in chart.series.iter().enumerate() {
            let Some(&val) = lookups[s_idx].get(&cat_idx) else {
                continue;
            };
            let x0 = map_linear(
                acc,
                val_axis.min,
                val_axis.max,
                plot_left,
                plot_left + plot_w,
            );
            acc += val;
            let x1 = map_linear(
                acc,
                val_axis.min,
                val_axis.max,
                plot_left,
                plot_left + plot_w,
            );
            let rect_x = x0.min(x1);
            let rect_w = if val > 0.0 {
                (x1 - x0).abs().max(0.5)
            } else if total == 0.0 {
                0.5
            } else {
                0.0
            };

            let _ = write!(svg, "<rect class=\"m{s_idx}\" x=\"");
            push_num(svg, rect_x);
            svg.push_str("\" y=\"");
            push_num(svg, by);
            svg.push_str("\" width=\"");
            push_num(svg, rect_w);
            svg.push_str("\" height=\"");
            push_num(svg, bar_h);
            svg.push_str("\"><title>");
            push_stacked_tooltip(svg, chart, series, cat_idx as f64, val, total);
            svg.push_str("</title></rect>\n");
        }

        if bar_h >= 7.5 && total > 0.0 {
            let end_x = map_linear(
                total,
                val_axis.min,
                val_axis.max,
                plot_left,
                plot_left + plot_w,
            );
            let val_str = format_value(total);
            value_labels.push_str("<text x=\"");
            push_num(&mut value_labels, end_x + 5.0);
            value_labels.push_str("\" y=\"");
            push_num(&mut value_labels, by + bar_h * 0.5 + 3.8);
            value_labels.push_str("\" text-anchor=\"start\">");
            push_xml_escaped(&mut value_labels, &val_str);
            value_labels.push_str("</text>\n");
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
/* Stacked vertical bar chart (numeric or time X)                             */
/* -------------------------------------------------------------------------- */

pub(super) fn render_stacked_vertical_bar_chart(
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
    let Some((_, max_total)) = chart.stacked_y_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let n_series = chart.series.len().max(1);
    let series_names: Vec<&str> = chart.series.iter().map(|s| s.name.as_str()).collect();

    let mut unique_x: Vec<f64> = Vec::new();
    for series in &chart.series {
        for &(raw_x, _) in &series.points {
            if raw_x.is_finite() {
                unique_x.push(if raw_x == 0.0 { 0.0 } else { raw_x });
            }
        }
    }
    if unique_x.is_empty() {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    }
    unique_x.sort_by(f64::total_cmp);
    unique_x.dedup_by(|a, b| a.to_bits() == b.to_bits());

    let x_index: HashMap<u64, usize> = unique_x
        .iter()
        .enumerate()
        .map(|(i, &x)| (x.to_bits(), i))
        .collect();
    let mut slot_vals: Vec<Vec<Option<f64>>> = vec![vec![None; n_series]; unique_x.len()];
    let mut slot_totals = vec![0.0_f64; unique_x.len()];
    for (s_idx, series) in chart.series.iter().enumerate() {
        for &(raw_x, raw_y) in &series.points {
            if !raw_x.is_finite() || !raw_y.is_finite() {
                continue;
            }
            let x = if raw_x == 0.0 { 0.0 } else { raw_x };
            if let Some(&xi) = x_index.get(&x.to_bits()) {
                let val = raw_y.max(0.0);
                let cell = &mut slot_vals[xi][s_idx];
                *cell = Some(cell.unwrap_or(0.0) + val);
                slot_totals[xi] += val;
            }
        }
    }

    let n_unique = unique_x.len().max(1);
    let slot_data = compute_bar_slot_data(&unique_x, chart.x_kind, x_min, x_max);
    let pad_x = slot_data * 0.6;
    let domain_min = x_min - pad_x;
    let domain_max = x_max + pad_x;
    let domain_span = (domain_max - domain_min).max(1e-12);

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let mut canvas_w = base_w.max(160);
    let mut canvas_h = base_h.max(120);

    let actual_max = slot_totals.iter().copied().fold(max_total, f64::max);
    let y_axis_preview = numeric_ticks(0.0, actual_max, 6, true);
    let max_y_label_w = max_tick_label_px(&y_axis_preview.ticks, 11.0);
    let y_label_pad = if chart.y_label.is_empty() { 0.0 } else { 18.0 };
    let est_left_m = OUTER_PAD + y_label_pad + max_y_label_w + 10.0;
    let est_right_m = OUTER_PAD + 16.0;
    let est_plot_w = (canvas_w as f64 - est_left_m - est_right_m).max(40.0);

    let effective_slots = (domain_span / slot_data).max(n_unique as f64);
    let raw_bar_w = (est_plot_w / effective_slots) * 0.8;
    if raw_bar_w < MIN_VERTICAL_BAR_W {
        let needed_plot_w = (MIN_VERTICAL_BAR_W / 0.8) * effective_slots;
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
    let y_axis = numeric_ticks(0.0, actual_max, target_y_ticks, true);

    let max_y_label_w = max_tick_label_px(&y_axis.ticks, 11.0);
    let left_m = (OUTER_PAD + y_label_pad + max_y_label_w + 10.0).min(canvas_w as f64 * 0.4);
    let tentative_plot_w = (canvas_w as f64 - left_m - OUTER_PAD - 16.0).max(40.0);

    let target_x_ticks = ((tentative_plot_w / 100.0).round() as usize).clamp(2, 12);
    let raw_x_ticks = match chart.x_kind {
        XAxisKind::Time { date_only } => time_ticks(x_min, x_max, target_x_ticks, date_only),
        XAxisKind::Numeric => numeric_ticks(x_min, x_max, target_x_ticks, false),
        XAxisKind::Category => unreachable!("category stacked bars use horizontal layout"),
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

    let slot_px = (slot_data / domain_span) * plot_w;
    let max_bar_w = 48.0_f64.min(plot_w * 0.6).max(MIN_VERTICAL_BAR_W);
    let bar_w = (slot_px * 0.8).clamp(MIN_VERTICAL_BAR_W, max_bar_w);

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

    svg.push_str("<g class=\"bars\">\n");
    for (x_idx, &x) in unique_x.iter().enumerate() {
        let cx = map_linear(x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
        let bx = cx - bar_w * 0.5;
        let total = slot_totals[x_idx];
        let mut acc = 0.0_f64;
        for (s_idx, series) in chart.series.iter().enumerate() {
            let Some(val) = slot_vals[x_idx][s_idx] else {
                continue;
            };
            let y0 = map_linear(acc, y_axis.min, y_axis.max, plot_bottom, plot_top);
            acc += val;
            let y1 = map_linear(acc, y_axis.min, y_axis.max, plot_bottom, plot_top);
            let rect_y = y0.min(y1);
            let rect_h = if val > 0.0 {
                (y0 - y1).abs().max(0.5)
            } else if total == 0.0 {
                0.5
            } else {
                0.0
            };

            let _ = write!(svg, "<rect class=\"m{s_idx}\" x=\"");
            push_num(svg, bx);
            svg.push_str("\" y=\"");
            push_num(svg, rect_y);
            svg.push_str("\" width=\"");
            push_num(svg, bar_w);
            svg.push_str("\" height=\"");
            push_num(svg, rect_h);
            svg.push_str("\"><title>");
            push_stacked_tooltip(svg, chart, series, x, val, total);
            svg.push_str("</title></rect>\n");
        }
    }
    svg.push_str("</g>\n</svg>\n");
}
