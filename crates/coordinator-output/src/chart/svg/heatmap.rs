/*!
 * SVG renderer for single-series and multi-series binned heatmaps.
 */

use std::fmt::Write as _;

use coordinator_fileformat::options::FormatOptions;

use super::chrome::{
    HEADING_HEIGHT, HEATMAP_LIGHT_STOPS, HEATMAP_RAMP_STEPS, MAX_AUTO_SVG_DIM, OUTER_PAD,
    layout_legend, write_heading, write_legend, write_svg_open, write_x_tick_labels,
    write_y_tick_labels,
};
use super::primitives::{
    max_tick_label_px, push_num, push_xml_escaped, series_rgb_light, text_px, truncate_label,
};
use crate::chart::model::{BinnedHeatmap, ChartModel, HeatmapChart, HeatmapYAxis, XAxisKind};
use crate::chart::ticks::{AxisTicks, HeatmapAxisBins, format_time_value, format_value};

/** Minimum readable vertical height per categorical heatmap row in pixels. */
const MIN_HEATMAP_CAT_ROW_H: f64 = 16.0;
/** Target square tile side length in pixels when `chart_bins = 0`. */
const DEFAULT_HEATMAP_TILE_PX: f64 = 10.0;

/* -------------------------------------------------------------------------- */
/* Heatmap chart                                                              */
/* -------------------------------------------------------------------------- */

pub(super) fn render_heatmap_chart(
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

    // Determine bin counts: explicit `chart_bins` along X, or ~10px square tiles.
    let max_x_bins = if options.chart_bins > 0 {
        usize::try_from(options.chart_bins)
            .unwrap_or(2_000)
            .clamp(1, 2_000)
    } else {
        ((tentative_plot_w / DEFAULT_HEATMAP_TILE_PX).floor() as usize).clamp(1, 2_000)
    };

    let max_y_bins = match &chart.y_axis {
        HeatmapYAxis::SingleStripe => 1,
        HeatmapYAxis::Category { categories, .. } => categories.len().max(1),
        HeatmapYAxis::Numeric { .. } => {
            let target_tile_px = if options.chart_bins > 0 {
                (tentative_plot_w / max_x_bins as f64).max(4.0)
            } else {
                DEFAULT_HEATMAP_TILE_PX
            };
            let max_y = if options.chart_bins > 0 {
                max_x_bins
            } else {
                2_000
            };
            ((tentative_plot_h / target_tile_px).floor() as usize).clamp(1, max_y)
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
