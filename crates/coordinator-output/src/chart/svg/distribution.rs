/*!
 * SVG renderers for statistical distribution charts (histograms and boxplots).
 */

use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, MAX_AUTO_SVG_DIM, OUTER_PAD, layout_legend, render_empty_svg,
    write_cartesian_axes, write_heading, write_horizontal_grid, write_legend, write_svg_open,
    write_vertical_grid, write_x_tick_labels,
};
use super::primitives::{
    map_linear, max_tick_label_px, push_num, push_xml_escaped, text_px, truncate_label,
};
use crate::chart::model::{BoxplotChart, ChartModel, HistogramChart};
use crate::chart::ticks::{AxisTicks, Tick, format_value, numeric_ticks};

/* -------------------------------------------------------------------------- */
/* Histogram chart                                                            */
/* -------------------------------------------------------------------------- */

pub(super) fn render_histogram_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &HistogramChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((x_min, x_max)) = chart.x_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let multi_series = chart.series_names.len() > 1;
    let series_names: Vec<&str> = chart.series_names.iter().map(String::as_str).collect();
    let canvas_w = base_w.max(160);
    let mut canvas_h = base_h.max(120);

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let legend = if model.show_legend || multi_series {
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
    let max_count = chart.max_bin_total() as f64;
    let y_axis = numeric_ticks(0.0, max_count, target_y_ticks, true);

    let max_y_label_w = max_tick_label_px(&y_axis.ticks, 11.0);
    let left_m = (OUTER_PAD + 18.0 + max_y_label_w + 10.0).min(canvas_w as f64 * 0.4);

    // Build X ticks positioned at bin boundaries.
    let mut boundary_ticks: Vec<Tick> = Vec::with_capacity(chart.bins.len() + 1);
    for (idx, bin) in chart.bins.iter().enumerate() {
        if idx == 0 {
            boundary_ticks.push(Tick {
                pos: bin.start,
                label: format_value(bin.start),
            });
        }
        boundary_ticks.push(Tick {
            pos: bin.end,
            label: format_value(bin.end),
        });
    }
    let x_axis = AxisTicks {
        min: x_min,
        max: x_max,
        ticks: boundary_ticks,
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

    let style_series = chart.series_names.len().max(1);
    write_svg_open(svg, canvas_w, canvas_h, style_series, false);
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
        "count",
    );

    svg.push_str("<g class=\"bars\">\n");
    for bin in &chart.bins {
        let x0 = map_linear(
            bin.start,
            x_axis.min,
            x_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        let x1 = map_linear(
            bin.end,
            x_axis.min,
            x_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        let raw_w = (x1 - x0).abs();
        let gap = if raw_w >= 4.0 { 1.0 } else { 0.0 };
        let bx = x0.min(x1) + gap * 0.5;
        let bw = (raw_w - gap).max(0.5);

        let start_str = format_value(bin.start);
        let end_str = format_value(bin.end);

        if !multi_series {
            let count = bin.counts.first().copied().unwrap_or(0);
            if count == 0 {
                continue;
            }
            let py = map_linear(count as f64, y_axis.min, y_axis.max, plot_bottom, plot_top);
            let rect_y = py.min(plot_bottom);
            let rect_h = (plot_bottom - py).abs().max(1.0);
            svg.push_str("<rect class=\"m0\" x=\"");
            push_num(svg, bx);
            svg.push_str("\" y=\"");
            push_num(svg, rect_y);
            svg.push_str("\" width=\"");
            push_num(svg, bw);
            svg.push_str("\" height=\"");
            push_num(svg, rect_h);
            svg.push_str("\"><title>[");
            push_xml_escaped(svg, &start_str);
            svg.push_str(", ");
            push_xml_escaped(svg, &end_str);
            let _ = writeln!(svg, "): {count}</title></rect>");
        } else {
            let bin_total: u64 = bin.counts.iter().copied().fold(0u64, u64::saturating_add);
            let mut acc = 0u64;
            for (s_idx, &count) in bin.counts.iter().enumerate() {
                if count == 0 {
                    continue;
                }
                let y0 = map_linear(acc as f64, y_axis.min, y_axis.max, plot_bottom, plot_top);
                acc = acc.saturating_add(count);
                let y1 = map_linear(acc as f64, y_axis.min, y_axis.max, plot_bottom, plot_top);
                let rect_y = y0.min(y1);
                let rect_h = (y0 - y1).abs().max(0.5);
                let name = chart.series_names.get(s_idx).map_or("", String::as_str);

                let _ = write!(svg, "<rect class=\"m{s_idx}\" x=\"");
                push_num(svg, bx);
                svg.push_str("\" y=\"");
                push_num(svg, rect_y);
                svg.push_str("\" width=\"");
                push_num(svg, bw);
                svg.push_str("\" height=\"");
                push_num(svg, rect_h);
                svg.push_str("\"><title>[");
                push_xml_escaped(svg, &start_str);
                svg.push_str(", ");
                push_xml_escaped(svg, &end_str);
                svg.push_str("), ");
                push_xml_escaped(svg, name);
                let _ = writeln!(svg, ": {count} (total: {bin_total})</title></rect>");
            }
        }
    }
    svg.push_str("</g>\n</svg>\n");
}

/* -------------------------------------------------------------------------- */
/* Boxplot chart                                                              */
/* -------------------------------------------------------------------------- */

pub(super) fn render_boxplot_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &BoxplotChart,
    base_w: usize,
    base_h: usize,
) {
    let Some((v_min, v_max)) = chart.value_bounds() else {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    };

    let n_boxes = chart.boxes.len().max(1);
    let canvas_w = base_w.max(180);
    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let top_m = OUTER_PAD + heading_h + 8.0;
    let bottom_m = OUTER_PAD
        + 22.0
        + if chart.value_label.is_empty() {
            0.0
        } else {
            18.0
        };

    let min_row_h = 34.0;
    let min_plot_h = n_boxes as f64 * min_row_h;
    let mut canvas_h = base_h.max(120);
    let required_h = (top_m + min_plot_h + bottom_m).ceil() as usize;
    if required_h > canvas_h {
        canvas_h = required_h.min(MAX_AUTO_SVG_DIM);
    }

    let max_cat_px = (canvas_w as f64 * 0.34).clamp(60.0, 220.0);
    let max_cat_cols = ((max_cat_px / (11.0 * 0.62)).floor() as usize).max(6);
    let truncated_names: Vec<(String, bool)> = chart
        .boxes
        .iter()
        .map(|b| truncate_label(&b.name, max_cat_cols))
        .collect();
    let max_name_w = truncated_names
        .iter()
        .map(|(s, _)| text_px(s, 11.0))
        .fold(24.0_f64, f64::max);
    let group_title_pad = if chart.group_label.is_empty() {
        0.0
    } else {
        18.0
    };
    let left_m = (OUTER_PAD + group_title_pad + max_name_w + 10.0).min(canvas_w as f64 * 0.45);
    let right_m = OUTER_PAD + 16.0;

    let plot_left = left_m;
    let plot_top = top_m;
    let plot_w = (canvas_w as f64 - plot_left - right_m).max(40.0);
    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let plot_bottom = plot_top + plot_h;
    let row_h = plot_h / n_boxes as f64;
    let box_h = (row_h * 0.56).clamp(8.0, 28.0);
    let cap_h = (box_h * 0.6).clamp(6.0, 18.0);

    let target_x_ticks = ((plot_w / 90.0).round() as usize).clamp(3, 10);
    let val_axis = numeric_ticks(v_min, v_max, target_x_ticks, false);

    write_svg_open(svg, canvas_w, canvas_h, chart.boxes.len(), false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }

    // Vertical gridlines.
    write_vertical_grid(svg, &val_axis, plot_left, plot_top, plot_w, plot_h);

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

    // Group labels on the left.
    svg.push_str("<g class=\"cat-labels\">\n");
    for (idx, (display, was_truncated)) in truncated_names.iter().enumerate() {
        let cy = plot_top + (idx as f64 + 0.5) * row_h + 4.0;
        svg.push_str("<text class=\"cat-label\" x=\"");
        push_num(svg, plot_left - 8.0);
        svg.push_str("\" y=\"");
        push_num(svg, cy);
        svg.push_str("\" text-anchor=\"end\">");
        push_xml_escaped(svg, display);
        if *was_truncated {
            svg.push_str("<title>");
            push_xml_escaped(svg, &chart.boxes[idx].name);
            svg.push_str("</title>");
        }
        svg.push_str("</text>\n");
    }
    svg.push_str("</g>\n");

    if !chart.value_label.is_empty() {
        svg.push_str("<text class=\"axis-label\" x=\"");
        push_num(svg, plot_left + plot_w * 0.5);
        svg.push_str("\" y=\"");
        push_num(svg, canvas_h as f64 - 6.0);
        svg.push_str("\">");
        push_xml_escaped(svg, &chart.value_label);
        svg.push_str("</text>\n");
    }
    if !chart.group_label.is_empty() {
        let ly = plot_top + plot_h * 0.5;
        svg.push_str("<text class=\"axis-label\" transform=\"rotate(-90 14 ");
        push_num(svg, ly);
        svg.push_str(")\" x=\"14\" y=\"");
        push_num(svg, ly);
        svg.push_str("\">");
        push_xml_escaped(svg, &chart.group_label);
        svg.push_str("</text>\n");
    }

    // Horizontal box-and-whisker elements.
    svg.push_str("<g class=\"boxplots\">\n");
    for (idx, b) in chart.boxes.iter().enumerate() {
        let cy = plot_top + (idx as f64 + 0.5) * row_h;
        let x_min_px = map_linear(
            b.min,
            val_axis.min,
            val_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        let x_q1_px = map_linear(
            b.q1,
            val_axis.min,
            val_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        let x_med_px = map_linear(
            b.median,
            val_axis.min,
            val_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        let x_q3_px = map_linear(
            b.q3,
            val_axis.min,
            val_axis.max,
            plot_left,
            plot_left + plot_w,
        );
        let x_max_px = map_linear(
            b.max,
            val_axis.min,
            val_axis.max,
            plot_left,
            plot_left + plot_w,
        );

        svg.push_str("<g class=\"box-item\"><title>");
        push_xml_escaped(svg, &b.name);
        svg.push_str(": min=");
        push_xml_escaped(svg, &format_value(b.min));
        svg.push_str(", Q1=");
        push_xml_escaped(svg, &format_value(b.q1));
        svg.push_str(", median=");
        push_xml_escaped(svg, &format_value(b.median));
        svg.push_str(", Q3=");
        push_xml_escaped(svg, &format_value(b.q3));
        svg.push_str(", max=");
        push_xml_escaped(svg, &format_value(b.max));
        let _ = writeln!(svg, " (n={})</title>", b.count);

        // Horizontal whisker from min to max.
        let _ = write!(svg, "<line class=\"m{idx}\" x1=\"");
        push_num(svg, x_min_px);
        svg.push_str("\" y1=\"");
        push_num(svg, cy);
        svg.push_str("\" x2=\"");
        push_num(svg, x_max_px);
        svg.push_str("\" y2=\"");
        push_num(svg, cy);
        svg.push_str("\"/>\n");

        // End-cap lines at min and max.
        let cap_top = cy - cap_h * 0.5;
        let cap_bot = cy + cap_h * 0.5;
        let _ = write!(svg, "<line class=\"m{idx}\" x1=\"");
        push_num(svg, x_min_px);
        svg.push_str("\" y1=\"");
        push_num(svg, cap_top);
        svg.push_str("\" x2=\"");
        push_num(svg, x_min_px);
        svg.push_str("\" y2=\"");
        push_num(svg, cap_bot);
        svg.push_str("\"/>\n");

        let _ = write!(svg, "<line class=\"m{idx}\" x1=\"");
        push_num(svg, x_max_px);
        svg.push_str("\" y1=\"");
        push_num(svg, cap_top);
        svg.push_str("\" x2=\"");
        push_num(svg, x_max_px);
        svg.push_str("\" y2=\"");
        push_num(svg, cap_bot);
        svg.push_str("\"/>\n");

        // Filled IQR box from Q1 to Q3.
        let box_x = x_q1_px.min(x_q3_px);
        let box_w = (x_q3_px - x_q1_px).abs().max(1.5);
        let box_y = cy - box_h * 0.5;
        let _ = write!(svg, "<rect class=\"m{idx}\" x=\"");
        push_num(svg, box_x);
        svg.push_str("\" y=\"");
        push_num(svg, box_y);
        svg.push_str("\" width=\"");
        push_num(svg, box_w);
        svg.push_str("\" height=\"");
        push_num(svg, box_h);
        svg.push_str("\" fill-opacity=\"0.35\"/>\n");

        // Bold vertical median line.
        let _ = write!(svg, "<line class=\"m{idx} box-median\" x1=\"");
        push_num(svg, x_med_px);
        svg.push_str("\" y1=\"");
        push_num(svg, box_y);
        svg.push_str("\" x2=\"");
        push_num(svg, x_med_px);
        svg.push_str("\" y2=\"");
        push_num(svg, box_y + box_h);
        svg.push_str("\"/>\n</g>\n");
    }
    svg.push_str("</g>\n</svg>\n");
}
