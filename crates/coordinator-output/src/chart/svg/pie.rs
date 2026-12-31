/*!
 * SVG renderer for pie and donut charts.
 */

use std::f64::consts::{FRAC_PI_2, PI, TAU};
use std::fmt::Write as _;

use super::chrome::{
    HEADING_HEIGHT, LEGEND_SWATCH, MAX_AUTO_SVG_DIM, OUTER_PAD, render_empty_svg, write_heading,
    write_svg_open,
};
use super::primitives::{push_num, push_xml_escaped, text_px, truncate_label};
use crate::chart::model::{ChartModel, PieChart};
use crate::chart::ticks::format_value;

/* -------------------------------------------------------------------------- */
/* Pie & Donut chart                                                          */
/* -------------------------------------------------------------------------- */

pub(super) fn render_pie_chart(
    svg: &mut String,
    model: &ChartModel,
    chart: &PieChart,
    base_w: usize,
    base_h: usize,
) {
    let n_slices = chart.slices.len();
    if n_slices == 0 || chart.total <= 0.0 || !chart.total.is_finite() {
        render_empty_svg(svg, base_w, base_h, &model.heading);
        return;
    }

    let heading_h = if model.heading.is_empty() {
        0.0
    } else {
        HEADING_HEIGHT
    };

    let mut canvas_w = base_w.max(260);
    let mut canvas_h = base_h.max(180);

    // Prepare right-side legend labels with percentages.
    let legend_row_h = 20.0;
    let total_legend_h = n_slices as f64 * legend_row_h;
    let needed_h = (OUTER_PAD * 2.0 + heading_h + total_legend_h + 12.0).ceil() as usize;
    if needed_h > canvas_h {
        canvas_h = needed_h.min(MAX_AUTO_SVG_DIM);
    }

    let max_legend_label_px = (canvas_w as f64 * 0.36).clamp(90.0, 260.0);
    let max_name_cols = (((max_legend_label_px - 64.0) / (11.0 * 0.62)).floor() as usize).max(6);

    struct SliceEntry {
        idx: usize,
        pct_str: String,
        display_legend: String,
        was_truncated: bool,
        frac: f64,
    }

    let mut entries: Vec<SliceEntry> = Vec::with_capacity(n_slices);
    let mut max_legend_w = 80.0_f64;
    for (idx, slice) in chart.slices.iter().enumerate() {
        let val = if slice.value.is_finite() {
            slice.value.max(0.0)
        } else {
            0.0
        };
        let frac = (val / chart.total).clamp(0.0, 1.0);
        let pct_str = format_percent(frac * 100.0);
        let (trunc_name, was_truncated) = truncate_label(&slice.name, max_name_cols);
        let display_legend = format!("{trunc_name} ({pct_str}%)");
        let item_w = LEGEND_SWATCH + 6.0 + text_px(&display_legend, 11.0);
        if item_w > max_legend_w {
            max_legend_w = item_w;
        }
        entries.push(SliceEntry {
            idx,
            pct_str,
            display_legend,
            was_truncated,
            frac,
        });
    }

    let legend_gap = 28.0;
    let min_pie_diameter = 120.0;
    let min_canvas_w =
        (OUTER_PAD * 2.0 + min_pie_diameter + legend_gap + max_legend_w).ceil() as usize;
    if min_canvas_w > canvas_w {
        canvas_w = min_canvas_w.min(MAX_AUTO_SVG_DIM);
    }

    let avail_h = (canvas_h as f64 - OUTER_PAD * 2.0 - heading_h).max(60.0);
    let avail_pie_w = (canvas_w as f64 - OUTER_PAD * 2.0 - legend_gap - max_legend_w).max(60.0);
    let outer_r = (avail_pie_w.min(avail_h) * 0.5 - 6.0).clamp(24.0, 220.0);
    let inner_r = if chart.donut { outer_r * 0.58 } else { 0.0 };

    let total_content_w = outer_r * 2.0 + legend_gap + max_legend_w;
    let content_left = ((canvas_w as f64 - total_content_w) * 0.5).max(OUTER_PAD);
    let cx = content_left + outer_r;
    let cy = OUTER_PAD + heading_h + avail_h * 0.5;
    let legend_x = cx + outer_r + legend_gap;
    let legend_start_y = (cy - total_legend_h * 0.5 + 14.0).max(OUTER_PAD + heading_h + 14.0);

    write_svg_open(svg, canvas_w, canvas_h, n_slices, false);
    if !model.heading.is_empty() {
        write_heading(svg, &model.heading, canvas_w as f64);
    }

    // Pie / donut slices starting at 12 o'clock (-PI/2) sweeping clockwise.
    svg.push_str("<g class=\"slices\">\n");
    let mut angle = -FRAC_PI_2;
    for entry in &entries {
        let i = entry.idx;
        let slice = &chart.slices[i];
        if entry.frac <= 0.0 {
            continue;
        }
        if entry.frac >= 1.0 - 1e-9 {
            // Full 360-degree single-slice case.
            if !chart.donut {
                let _ = write!(svg, "<circle class=\"m{i}\" cx=\"");
                push_num(svg, cx);
                svg.push_str("\" cy=\"");
                push_num(svg, cy);
                svg.push_str("\" r=\"");
                push_num(svg, outer_r);
                svg.push_str("\"><title>");
                push_pie_tooltip(svg, &slice.name, slice.value, &entry.pct_str);
                svg.push_str("</title></circle>\n");
            } else {
                // Two 180-degree outer arcs + counter-clockwise inner arcs with evenodd fill.
                let _ = write!(svg, "<path class=\"m{i}\" fill-rule=\"evenodd\" d=\"M ");
                push_num(svg, cx);
                svg.push(' ');
                push_num(svg, cy - outer_r);
                svg.push_str(" A ");
                push_num(svg, outer_r);
                svg.push(' ');
                push_num(svg, outer_r);
                svg.push_str(" 0 1 1 ");
                push_num(svg, cx);
                svg.push(' ');
                push_num(svg, cy + outer_r);
                svg.push_str(" A ");
                push_num(svg, outer_r);
                svg.push(' ');
                push_num(svg, outer_r);
                svg.push_str(" 0 1 1 ");
                push_num(svg, cx);
                svg.push(' ');
                push_num(svg, cy - outer_r);
                svg.push_str(" Z M ");
                push_num(svg, cx);
                svg.push(' ');
                push_num(svg, cy - inner_r);
                svg.push_str(" A ");
                push_num(svg, inner_r);
                svg.push(' ');
                push_num(svg, inner_r);
                svg.push_str(" 0 1 0 ");
                push_num(svg, cx);
                svg.push(' ');
                push_num(svg, cy + inner_r);
                svg.push_str(" A ");
                push_num(svg, inner_r);
                svg.push(' ');
                push_num(svg, inner_r);
                svg.push_str(" 0 1 0 ");
                push_num(svg, cx);
                svg.push(' ');
                push_num(svg, cy - inner_r);
                svg.push_str(" Z\"><title>");
                push_pie_tooltip(svg, &slice.name, slice.value, &entry.pct_str);
                svg.push_str("</title></path>\n");
            }
            continue;
        }

        let sweep = entry.frac * TAU;
        let a0 = angle;
        let a1 = angle + sweep;
        angle = a1;
        let large_arc = if sweep > PI { 1 } else { 0 };

        let ox0 = cx + outer_r * a0.cos();
        let oy0 = cy + outer_r * a0.sin();
        let ox1 = cx + outer_r * a1.cos();
        let oy1 = cy + outer_r * a1.sin();

        let _ = write!(svg, "<path class=\"m{i}\" d=\"");
        if !chart.donut {
            svg.push_str("M ");
            push_num(svg, cx);
            svg.push(' ');
            push_num(svg, cy);
            svg.push_str(" L ");
            push_num(svg, ox0);
            svg.push(' ');
            push_num(svg, oy0);
            svg.push_str(" A ");
            push_num(svg, outer_r);
            svg.push(' ');
            push_num(svg, outer_r);
            let _ = write!(svg, " 0 {large_arc} 1 ");
            push_num(svg, ox1);
            svg.push(' ');
            push_num(svg, oy1);
            svg.push_str(" Z");
        } else {
            let ix0 = cx + inner_r * a0.cos();
            let iy0 = cy + inner_r * a0.sin();
            let ix1 = cx + inner_r * a1.cos();
            let iy1 = cy + inner_r * a1.sin();

            svg.push_str("M ");
            push_num(svg, ox0);
            svg.push(' ');
            push_num(svg, oy0);
            svg.push_str(" A ");
            push_num(svg, outer_r);
            svg.push(' ');
            push_num(svg, outer_r);
            let _ = write!(svg, " 0 {large_arc} 1 ");
            push_num(svg, ox1);
            svg.push(' ');
            push_num(svg, oy1);
            svg.push_str(" L ");
            push_num(svg, ix1);
            svg.push(' ');
            push_num(svg, iy1);
            svg.push_str(" A ");
            push_num(svg, inner_r);
            svg.push(' ');
            push_num(svg, inner_r);
            let _ = write!(svg, " 0 {large_arc} 0 ");
            push_num(svg, ix0);
            svg.push(' ');
            push_num(svg, iy0);
            svg.push_str(" Z");
        }
        svg.push_str("\"><title>");
        push_pie_tooltip(svg, &slice.name, slice.value, &entry.pct_str);
        svg.push_str("</title></path>\n");
    }
    svg.push_str("</g>\n");

    // Centered total and label inside the donut hole.
    if chart.donut {
        let total_str = format_value(chart.total);
        let hole_cols = (((inner_r * 1.7) / (11.0 * 0.62)).floor() as usize).max(4);
        let raw_label = if chart.value_name.is_empty() {
            "Total"
        } else {
            chart.value_name.as_str()
        };
        let (hole_label, _) = truncate_label(raw_label, hole_cols);

        svg.push_str("<text class=\"donut-total\" x=\"");
        push_num(svg, cx);
        svg.push_str("\" y=\"");
        push_num(svg, cy + 2.0);
        svg.push_str("\">");
        push_xml_escaped(svg, &total_str);
        svg.push_str("</text>\n");

        svg.push_str("<text class=\"donut-label\" x=\"");
        push_num(svg, cx);
        svg.push_str("\" y=\"");
        push_num(svg, cy + 17.0);
        svg.push_str("\">");
        push_xml_escaped(svg, &hole_label);
        svg.push_str("</text>\n");
    }

    // Right-side legend with swatches, names, and percentages.
    svg.push_str("<g class=\"legend\">\n");
    for (row_idx, entry) in entries.iter().enumerate() {
        let i = entry.idx;
        let ly = legend_start_y + row_idx as f64 * legend_row_h;
        let _ = write!(svg, "<rect class=\"k{i}\" x=\"");
        push_num(svg, legend_x);
        svg.push_str("\" y=\"");
        push_num(svg, ly - 9.0);
        svg.push_str("\" width=\"10\" height=\"10\"/>\n");
        let _ = write!(svg, "<text class=\"k{i}\" x=\"");
        push_num(svg, legend_x + LEGEND_SWATCH + 6.0);
        svg.push_str("\" y=\"");
        push_num(svg, ly);
        svg.push_str("\">");
        push_xml_escaped(svg, &entry.display_legend);
        if entry.was_truncated {
            svg.push_str("<title>");
            push_pie_tooltip(
                svg,
                &chart.slices[i].name,
                chart.slices[i].value,
                &entry.pct_str,
            );
            svg.push_str("</title>");
        }
        svg.push_str("</text>\n");
    }
    svg.push_str("</g>\n</svg>\n");
}

fn push_pie_tooltip(svg: &mut String, name: &str, value: f64, pct_str: &str) {
    push_xml_escaped(svg, name);
    svg.push_str(": ");
    push_xml_escaped(svg, &format_value(value));
    svg.push_str(" (");
    push_xml_escaped(svg, pct_str);
    svg.push_str("%)");
}

/** Format a percentage value in `[0, 100]` to at most 1 decimal place without trailing `.0`. */
fn format_percent(pct: f64) -> String {
    if !pct.is_finite() || pct <= 0.0 {
        return "0".to_owned();
    }
    let rounded = (pct * 10.0).round() / 10.0;
    if (rounded - rounded.round()).abs() < 1e-6 {
        format!("{}", rounded.round() as i64)
    } else {
        format!("{rounded:.1}")
    }
}
