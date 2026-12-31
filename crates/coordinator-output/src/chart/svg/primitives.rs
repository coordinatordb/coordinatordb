/*!
 * Low-level SVG rendering primitives: palettes, scaling, downsampling, text metrics,
 * tooltips, and XML escaping.
 */

use std::fmt::Write as _;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::chart::model::{SeriesData, StandardChart, XAxisKind};
use crate::chart::ticks::{Tick, format_time_value, format_value};

/** Maximum raw vertices per line polyline before pixel-column min/max decimation kicks in. */
pub(super) const MAX_POLYLINE_POINTS: usize = 8_000;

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

/**
 * Estimate the data-space width of one bar group slot from sorted unique X coordinates.
 */
pub(super) fn compute_bar_slot_data(
    unique_x: &[f64],
    x_kind: XAxisKind,
    x_min: f64,
    x_max: f64,
) -> f64 {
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

pub(super) fn push_stacked_tooltip(
    svg: &mut String,
    chart: &StandardChart,
    series: &SeriesData,
    x: f64,
    val: f64,
    total: f64,
) {
    push_standard_x_value(svg, chart, x);
    svg.push_str(", ");
    push_xml_escaped(svg, &series.name);
    svg.push_str(": ");
    push_xml_escaped(svg, &format_value(val));
    svg.push_str(" (total: ");
    push_xml_escaped(svg, &format_value(total));
    svg.push(')');
}

pub(super) fn push_x_value(svg: &mut String, x_kind: XAxisKind, categories: &[String], x: f64) {
    match x_kind {
        XAxisKind::Category => {
            let idx = x.round().max(0.0) as usize;
            if let Some(cat) = categories.get(idx) {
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

/* -------------------------------------------------------------------------- */
/* Tooltip, downsampling, color, coordinate & XML helpers                     */
/* -------------------------------------------------------------------------- */

pub(super) fn push_standard_tooltip(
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

pub(super) fn push_standard_x_value(svg: &mut String, chart: &StandardChart, x: f64) {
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
pub(super) fn downsample_polyline(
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
pub(super) fn sample_indices(len: usize, max_count: usize) -> Vec<usize> {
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

pub(super) fn map_linear(v: f64, lo: f64, hi: f64, out_lo: f64, out_hi: f64) -> f64 {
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

pub(super) fn series_rgb_light(idx: usize) -> (u8, u8, u8) {
    if idx < LIGHT_PALETTE.len() {
        LIGHT_PALETTE[idx]
    } else {
        let hue = (idx as f64 * 137.508) % 360.0;
        hsl_to_rgb(hue, 0.72, 0.46)
    }
}

pub(super) fn series_rgb_dark(idx: usize) -> (u8, u8, u8) {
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

pub(super) fn sample_ramp(stops: &[(u8, u8, u8); 5], t: f64) -> (u8, u8, u8) {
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

pub(super) fn text_px(s: &str, font_size: f64) -> f64 {
    UnicodeWidthStr::width(s) as f64 * font_size * 0.62
}

pub(super) fn max_tick_label_px(ticks: &[Tick], font_size: f64) -> f64 {
    ticks
        .iter()
        .map(|t| text_px(&t.label, font_size))
        .fold(16.0_f64, f64::max)
}

pub(super) fn truncate_label(s: &str, max_cols: usize) -> (String, bool) {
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
pub(super) fn push_num(out: &mut String, v: f64) {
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
pub(super) fn push_xml_escaped(out: &mut String, text: &str) {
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
