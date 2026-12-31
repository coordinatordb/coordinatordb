/*!
 * Standalone SVG renderer for [`ChartModel`].
 *
 * Produces self-contained, zero-script SVG documents with embedded light and dark
 * theme stylesheets (`@media (prefers-color-scheme: dark)`), interactive series
 * classes (`m0`, `m1`, ... for marks and `k0`, `k1`, ... for legend entries), and
 * native `<title>` hover tooltips on every plotted element.
 */

mod bar;
mod candlestick;
mod chrome;
mod distribution;
mod heatmap;
mod line;
mod pie;
mod primitives;
mod scatter;
mod sparkline;

#[cfg(test)]
mod tests;

use std::io::Write;

use coordinator_fileformat::options::FormatOptions;
use coordinator_types::Result;

use super::model::{ChartContent, ChartModel, StandardKind, XAxisKind, resolve_svg_size};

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
            chrome::render_empty_svg(&mut svg, base_w, base_h, &options.chart_heading);
        }
        Some(chart_model) => match &chart_model.content {
            ChartContent::Standard(chart) => {
                if chart.series.is_empty() || chart.series.iter().all(|s| s.points.is_empty()) {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    match chart.kind {
                        StandardKind::Line => {
                            line::render_line_chart(&mut svg, chart_model, chart, base_w, base_h);
                        }
                        StandardKind::Area => {
                            line::render_area_chart(&mut svg, chart_model, chart, base_w, base_h);
                        }
                        StandardKind::Step => {
                            line::render_step_chart(&mut svg, chart_model, chart, base_w, base_h);
                        }
                        StandardKind::StackedArea => {
                            line::render_stacked_area_chart(
                                &mut svg,
                                chart_model,
                                chart,
                                base_w,
                                base_h,
                            );
                        }
                        StandardKind::Bar => {
                            if chart.x_kind == XAxisKind::Category {
                                bar::render_horizontal_bar_chart(
                                    &mut svg,
                                    chart_model,
                                    chart,
                                    base_w,
                                    base_h,
                                );
                            } else {
                                bar::render_vertical_bar_chart(
                                    &mut svg,
                                    chart_model,
                                    chart,
                                    base_w,
                                    base_h,
                                );
                            }
                        }
                        StandardKind::StackedBar => {
                            if chart.x_kind == XAxisKind::Category {
                                bar::render_stacked_horizontal_bar_chart(
                                    &mut svg,
                                    chart_model,
                                    chart,
                                    base_w,
                                    base_h,
                                );
                            } else {
                                bar::render_stacked_vertical_bar_chart(
                                    &mut svg,
                                    chart_model,
                                    chart,
                                    base_w,
                                    base_h,
                                );
                            }
                        }
                        StandardKind::Scatter => {
                            scatter::render_scatter_chart(
                                &mut svg,
                                chart_model,
                                chart,
                                base_w,
                                base_h,
                            );
                        }
                    }
                }
            }
            ChartContent::Heatmap(heatmap) => {
                if heatmap.samples.is_empty() {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    heatmap::render_heatmap_chart(
                        &mut svg,
                        chart_model,
                        heatmap,
                        options,
                        base_w,
                        base_h,
                    );
                }
            }
            ChartContent::Histogram(hist) => {
                if hist.bins.is_empty() {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    distribution::render_histogram_chart(
                        &mut svg,
                        chart_model,
                        hist,
                        base_w,
                        base_h,
                    );
                }
            }
            ChartContent::Boxplot(boxplot) => {
                if boxplot.boxes.is_empty() {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    distribution::render_boxplot_chart(
                        &mut svg,
                        chart_model,
                        boxplot,
                        base_w,
                        base_h,
                    );
                }
            }
            ChartContent::Candlestick(candles) => {
                if candles.candles.is_empty() {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    candlestick::render_candlestick_chart(
                        &mut svg,
                        chart_model,
                        candles,
                        base_w,
                        base_h,
                    );
                }
            }
            ChartContent::Bubble(bubble) => {
                if bubble.series.is_empty() || bubble.series.iter().all(|s| s.points.is_empty()) {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    scatter::render_bubble_chart(&mut svg, chart_model, bubble, base_w, base_h);
                }
            }
            ChartContent::Pie(pie) => {
                if pie.slices.is_empty() || pie.total <= 0.0 || !pie.total.is_finite() {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    pie::render_pie_chart(&mut svg, chart_model, pie, base_w, base_h);
                }
            }
            ChartContent::Sparkline(spark) => {
                if spark.series.is_empty() || spark.series.iter().all(|s| s.values.is_empty()) {
                    chrome::render_empty_svg(&mut svg, base_w, base_h, &chart_model.heading);
                } else {
                    sparkline::render_sparkline_chart(
                        &mut svg,
                        chart_model,
                        spark,
                        base_w,
                        options.chart_svg_height,
                    );
                }
            }
        },
    }

    out.write_all(svg.as_bytes())?;
    Ok(())
}
