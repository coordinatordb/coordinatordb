/*!
 * SVG renderer for small-multiples sparkline charts.
 */

use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, MAX_AUTO_SVG_DIM, OUTER_PAD, render_empty_svg, write_heading, write_svg_open,
};
use super::primitives::{
    MAX_POLYLINE_POINTS, map_linear, push_num, push_xml_escaped, sample_indices, text_px,
    truncate_label,
};
use crate::chart::model::{ChartModel, SparklineChart};
use crate::chart::ticks::format_value;

/* -------------------------------------------------------------------------- */
/* Sparkline chart                                                            */
/* -------------------------------------------------------------------------- */

pub(super) fn render_sparkline_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &SparklineChart,
    base_w: usize,
    requested_svg_height: u64,
) {
    let n_rows = chart.series.len();
    if n_rows == 0 {
        render_empty_svg(svg, base_w, 120, &model.heading);
        return;
    }

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let row_h = 34.0;
    let ideal_h = (OUTER_PAD * 2.0 + heading_h + n_rows as f64 * row_h + 4.0).ceil() as usize;
    let canvas_h = if requested_svg_height > 0 {
        usize::try_from(requested_svg_height)
            .unwrap_or(ideal_h)
            .max(ideal_h)
            .clamp(56, MAX_AUTO_SVG_DIM)
    } else {
        ideal_h.clamp(56, MAX_AUTO_SVG_DIM)
    };
    let canvas_w = base_w.max(280);

    // Measure left labels and right stats strings.
    let max_label_px = (canvas_w as f64 * 0.28).clamp(60.0, 200.0);
    let max_label_cols = ((max_label_px / (11.0 * 0.62)).floor() as usize).max(6);
    let labels: Vec<(String, bool)> = chart
        .series
        .iter()
        .map(|s| truncate_label(&s.name, max_label_cols))
        .collect();
    let label_col_w = labels
        .iter()
        .map(|(s, _)| text_px(s, 11.0))
        .fold(28.0_f64, f64::max)
        .min(max_label_px);

    let stats_strings: Vec<String> = chart
        .series
        .iter()
        .map(|s| {
            format!(
                "min {} / max {} / last {}",
                format_value(s.min),
                format_value(s.max),
                format_value(s.last)
            )
        })
        .collect();
    let stats_col_w = stats_strings
        .iter()
        .map(|s| text_px(s, 11.0))
        .fold(80.0_f64, f64::max)
        .min(canvas_w as f64 * 0.44);

    let strip_left = OUTER_PAD + label_col_w + 12.0;
    let strip_right = (canvas_w as f64 - OUTER_PAD - stats_col_w - 12.0).max(strip_left + 40.0);
    let strip_w = (strip_right - strip_left).max(40.0);
    let actual_row_h =
        ((canvas_h as f64 - OUTER_PAD * 2.0 - heading_h) / n_rows as f64).clamp(row_h, 64.0);

    write_svg_open(svg, canvas_w, canvas_h, n_rows, false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }

    let mut baselines = String::new();
    let mut areas = String::new();
    let mut lines = String::new();
    let mut dots = String::new();
    let mut label_els = String::new();
    let mut stats_els = String::new();

    for (idx, series) in chart.series.iter().enumerate() {
        let row_top = OUTER_PAD + heading_h + idx as f64 * actual_row_h;
        let strip_top = row_top + 5.0;
        let strip_bottom = row_top + actual_row_h - 6.0;
        let strip_mid = (strip_top + strip_bottom) * 0.5;
        let text_y = row_top + actual_row_h * 0.5 + 3.8;

        // Subtle horizontal baseline.
        baselines.push_str("<line class=\"spark-base\" x1=\"");
        push_num(&mut baselines, strip_left);
        baselines.push_str("\" y1=\"");
        push_num(&mut baselines, strip_bottom);
        baselines.push_str("\" x2=\"");
        push_num(&mut baselines, strip_left + strip_w);
        baselines.push_str("\" y2=\"");
        push_num(&mut baselines, strip_bottom);
        baselines.push_str("\"/>\n");

        // Left series label.
        let (ref disp_label, was_trunc) = labels[idx];
        label_els.push_str("<text class=\"cat-label\" x=\"");
        push_num(&mut label_els, strip_left - 10.0);
        label_els.push_str("\" y=\"");
        push_num(&mut label_els, text_y);
        label_els.push_str("\" text-anchor=\"end\">");
        push_xml_escaped(&mut label_els, disp_label);
        if was_trunc {
            label_els.push_str("<title>");
            push_xml_escaped(&mut label_els, &series.name);
            label_els.push_str("</title>");
        }
        label_els.push_str("</text>\n");

        // Right-aligned min / max / last stats.
        stats_els.push_str("<text class=\"spark-stats\" x=\"");
        push_num(&mut stats_els, canvas_w as f64 - OUTER_PAD);
        stats_els.push_str("\" y=\"");
        push_num(&mut stats_els, text_y);
        stats_els.push_str("\">");
        push_xml_escaped(&mut stats_els, &stats_strings[idx]);
        stats_els.push_str("</text>\n");

        if series.values.is_empty() {
            continue;
        }

        let span = series.max - series.min;
        let constant = !span.is_finite()
            || span.abs() <= f64::EPSILON * series.max.abs().max(series.min.abs()).max(1.0);
        let map_val_y = |v: f64| -> f64 {
            if constant || !v.is_finite() {
                strip_mid
            } else {
                map_linear(
                    v,
                    series.min,
                    series.max,
                    strip_bottom - 2.0,
                    strip_top + 2.0,
                )
            }
        };

        let sample_idx = sample_indices(series.values.len(), MAX_POLYLINE_POINTS / 2);
        let n_pts = series.values.len();
        let coords: Vec<(f64, f64)> = sample_idx
            .iter()
            .map(|&i| {
                let px = if n_pts <= 1 {
                    strip_left + strip_w * 0.5
                } else {
                    strip_left + (i as f64 / (n_pts - 1) as f64) * strip_w
                };
                (px, map_val_y(series.values[i]))
            })
            .collect();

        let mut tip = String::new();
        push_xml_escaped(&mut tip, &series.name);
        tip.push_str(": ");
        push_xml_escaped(&mut tip, &stats_strings[idx]);
        let _ = write!(tip, " (n={n_pts})");

        if coords.len() >= 2 {
            // Light area fill under the sparkline.
            let _ = write!(
                areas,
                "<polygon class=\"m{idx}\" fill-opacity=\"0.18\" points=\""
            );
            push_num(&mut areas, coords[0].0);
            areas.push(',');
            push_num(&mut areas, strip_bottom);
            for &(px, py) in &coords {
                areas.push(' ');
                push_num(&mut areas, px);
                areas.push(',');
                push_num(&mut areas, py);
            }
            areas.push(' ');
            push_num(&mut areas, coords[coords.len() - 1].0);
            areas.push(',');
            push_num(&mut areas, strip_bottom);
            areas.push_str("\"><title>");
            areas.push_str(&tip);
            areas.push_str("</title></polygon>\n");

            // Crisp mini polyline.
            let _ = write!(lines, "<polyline class=\"m{idx}\" fill=\"none\" points=\"");
            for (k, &(px, py)) in coords.iter().enumerate() {
                if k > 0 {
                    lines.push(' ');
                }
                push_num(&mut lines, px);
                lines.push(',');
                push_num(&mut lines, py);
            }
            lines.push_str("\"><title>");
            lines.push_str(&tip);
            lines.push_str("</title></polyline>\n");
        }

        // Final-value dot.
        if let Some(&(last_x, last_y)) = coords.last() {
            let _ = write!(dots, "<circle class=\"m{idx}\" cx=\"");
            push_num(&mut dots, last_x);
            dots.push_str("\" cy=\"");
            push_num(&mut dots, last_y);
            dots.push_str("\" r=\"2.8\"><title>");
            push_xml_escaped(&mut dots, &series.name);
            dots.push_str(" last: ");
            push_xml_escaped(&mut dots, &format_value(series.last));
            dots.push_str("</title></circle>\n");
        }
    }

    svg.push_str("<g class=\"sparklines\">\n");
    svg.push_str(&baselines);
    svg.push_str("<g class=\"areas\">\n");
    svg.push_str(&areas);
    svg.push_str("</g>\n<g class=\"spark-lines\">\n");
    svg.push_str(&lines);
    svg.push_str("</g>\n<g class=\"spark-dots\">\n");
    svg.push_str(&dots);
    svg.push_str("</g>\n<g class=\"cat-labels\">\n");
    svg.push_str(&label_els);
    svg.push_str("</g>\n<g class=\"spark-meta\">\n");
    svg.push_str(&stats_els);
    svg.push_str("</g>\n</g>\n</svg>\n");
}
