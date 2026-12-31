/*!
 * SVG renderer for financial OHLC candlestick charts.
 */

use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, MAX_AUTO_SVG_DIM, OUTER_PAD, render_empty_svg, write_cartesian_axes,
    write_heading, write_horizontal_grid, write_svg_open,
};
use super::primitives::{
    compute_bar_slot_data, map_linear, max_tick_label_px, push_num, push_x_value, push_xml_escaped,
    text_px,
};
use crate::chart::model::{CandlestickChart, ChartModel, XAxisKind};
use crate::chart::ticks::{AxisTicks, Tick, format_value, numeric_ticks, time_ticks};

/* -------------------------------------------------------------------------- */
/* Candlestick chart                                                          */
/* -------------------------------------------------------------------------- */

pub(super) fn render_candlestick_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &CandlestickChart,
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

    let (slot_data, domain_min, domain_max, n_slots) = match chart.x_kind {
        XAxisKind::Category => {
            let n = chart.categories.len().max(chart.candles.len()).max(1);
            (1.0, -0.5, n as f64 - 0.5, n)
        }
        _ => {
            let mut unique_x: Vec<f64> = chart
                .candles
                .iter()
                .filter_map(|c| {
                    c.x.is_finite()
                        .then_some(if c.x == 0.0 { 0.0 } else { c.x })
                })
                .collect();
            unique_x.sort_by(f64::total_cmp);
            unique_x.dedup_by(|a, b| (*a - *b).abs() <= 1e-12 * a.abs().max(b.abs()).max(1.0));
            let slot = compute_bar_slot_data(&unique_x, chart.x_kind, x_min, x_max);
            let pad = slot * 0.6;
            (slot, x_min - pad, x_max + pad, unique_x.len().max(1))
        }
    };
    let domain_span = (domain_max - domain_min).max(1e-12);

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };
    let mut canvas_w = base_w.max(160);
    let mut canvas_h = base_h.max(120);

    let y_preview = numeric_ticks(y_min, y_max, 6, false);
    let y_label_pad = if chart.y_label.is_empty() { 0.0 } else { 18.0 };
    let est_left_m = OUTER_PAD + y_label_pad + max_tick_label_px(&y_preview.ticks, 11.0) + 10.0;
    let est_right_m = OUTER_PAD + 16.0;
    let est_plot_w = (canvas_w as f64 - est_left_m - est_right_m).max(40.0);

    let effective_slots = (domain_span / slot_data).max(n_slots as f64);
    let min_candle_body = 2.0;
    if (est_plot_w / effective_slots) * 0.68 < min_candle_body {
        let needed_plot_w = (min_candle_body / 0.68) * effective_slots;
        let needed_w = (est_left_m + needed_plot_w + est_right_m).ceil() as usize;
        canvas_w = needed_w.clamp(canvas_w, MAX_AUTO_SVG_DIM);
    }

    let top_m = OUTER_PAD + heading_h + 8.0;
    let bottom_m = OUTER_PAD + 22.0 + if chart.x_label.is_empty() { 0.0 } else { 18.0 };
    let min_canvas_h = (top_m + bottom_m + 140.0).ceil() as usize;
    if canvas_h < min_canvas_h {
        canvas_h = min_canvas_h.min(MAX_AUTO_SVG_DIM);
    }

    let plot_h = (canvas_h as f64 - top_m - bottom_m).max(20.0);
    let target_y_ticks = ((plot_h / 45.0).round() as usize).clamp(3, 10);
    let y_axis = numeric_ticks(y_min, y_max, target_y_ticks, false);

    let max_y_label_w = max_tick_label_px(&y_axis.ticks, 11.0);
    let left_m = (OUTER_PAD + y_label_pad + max_y_label_w + 10.0).min(canvas_w as f64 * 0.4);
    let tentative_plot_w = (canvas_w as f64 - left_m - OUTER_PAD - 16.0).max(40.0);

    let target_x_ticks = ((tentative_plot_w / 100.0).round() as usize).clamp(2, 12);
    let x_axis = match chart.x_kind {
        XAxisKind::Category => {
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
                min: domain_min,
                max: domain_max,
                ticks,
            }
        }
        XAxisKind::Time { date_only } => {
            let raw = time_ticks(x_min, x_max, target_x_ticks, date_only);
            AxisTicks {
                min: domain_min,
                max: domain_max,
                ticks: raw
                    .ticks
                    .into_iter()
                    .filter(|t| t.pos >= domain_min && t.pos <= domain_max)
                    .collect(),
            }
        }
        XAxisKind::Numeric => {
            let raw = numeric_ticks(x_min, x_max, target_x_ticks, false);
            AxisTicks {
                min: domain_min,
                max: domain_max,
                ticks: raw
                    .ticks
                    .into_iter()
                    .filter(|t| t.pos >= domain_min && t.pos <= domain_max)
                    .collect(),
            }
        }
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
    let body_w = (slot_px * 0.68).clamp(1.5, 28.0);

    write_svg_open(svg, canvas_w, canvas_h, 0, false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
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

    svg.push_str("<g class=\"candles\">\n");
    for c in &chart.candles {
        let cls = if c.close >= c.open {
            "candle-bull"
        } else {
            "candle-bear"
        };
        let cx = map_linear(c.x, x_axis.min, x_axis.max, plot_left, plot_left + plot_w);
        let y_high = map_linear(c.high, y_axis.min, y_axis.max, plot_bottom, plot_top);
        let y_low = map_linear(c.low, y_axis.min, y_axis.max, plot_bottom, plot_top);
        let y_open = map_linear(c.open, y_axis.min, y_axis.max, plot_bottom, plot_top);
        let y_close = map_linear(c.close, y_axis.min, y_axis.max, plot_bottom, plot_top);

        let raw_body_h = (y_open - y_close).abs();
        let (body_y, body_h) = if raw_body_h < 1.0 {
            ((y_open + y_close) * 0.5 - 0.5, 1.0)
        } else {
            (y_open.min(y_close), raw_body_h)
        };

        let _ = write!(svg, "<g class=\"{cls}\"><title>");
        push_x_value(svg, chart.x_kind, &chart.categories, c.x);
        svg.push_str(" | O: ");
        push_xml_escaped(svg, &format_value(c.open));
        svg.push_str(" H: ");
        push_xml_escaped(svg, &format_value(c.high));
        svg.push_str(" L: ");
        push_xml_escaped(svg, &format_value(c.low));
        svg.push_str(" C: ");
        push_xml_escaped(svg, &format_value(c.close));
        svg.push_str("</title>\n");

        // Vertical wick from high to low.
        let _ = write!(svg, "<line class=\"{cls}\" x1=\"");
        push_num(svg, cx);
        svg.push_str("\" y1=\"");
        push_num(svg, y_high);
        svg.push_str("\" x2=\"");
        push_num(svg, cx);
        svg.push_str("\" y2=\"");
        push_num(svg, y_low);
        svg.push_str("\"/>\n");

        // Candle body between open and close.
        let _ = write!(svg, "<rect class=\"{cls}\" x=\"");
        push_num(svg, cx - body_w * 0.5);
        svg.push_str("\" y=\"");
        push_num(svg, body_y);
        svg.push_str("\" width=\"");
        push_num(svg, body_w);
        svg.push_str("\" height=\"");
        push_num(svg, body_h);
        svg.push_str("\"/>\n</g>\n");
    }
    svg.push_str("</g>\n</svg>\n");
}
