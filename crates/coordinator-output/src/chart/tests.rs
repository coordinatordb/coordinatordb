/*! Comprehensive unit tests for the `chart` output format and renderers. */

use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::options::{ChartColor, ChartKind, ChartRender, FormatOptions};
use coordinator_fileformat::output::{OutputBatch, OutputWriter};
use coordinator_types::{DataType, ErrorCode, Row, Value};

use super::model::{
    ChartCollector, ChartContent, ChartModel, HeatmapYAxis, ResolvedKind, TerminalContext,
    XAxisKind,
};
use super::{ChartWriter, content_type_for};
use crate::{CollectedSource, Format, Style, render, render_with_terminal, schema};

fn cols(defs: &[(&str, &str)]) -> Vec<InputColumn> {
    let names: Vec<String> = defs.iter().map(|(n, _)| (*n).to_owned()).collect();
    let types: Vec<DataType> = defs
        .iter()
        .map(|(_, ty)| DataType::from_name(ty).expect("valid test DataType"))
        .collect();
    schema(&names, &types)
}

fn collect_model(
    defs: &[(&str, &str)],
    rows: Vec<Row>,
    options: &FormatOptions,
) -> Option<ChartModel> {
    let columns = cols(defs);
    let mut collector = ChartCollector::new(&columns, options).expect("valid chart schema");
    collector
        .push_batch(OutputBatch::new(&columns, &rows).expect("valid batch"))
        .expect("push_batch succeeded");
    collector.finish().expect("finish succeeded")
}

fn render_chart(
    defs: &[(&str, &str)],
    rows: Vec<Row>,
    options: &FormatOptions,
    terminal: TerminalContext,
) -> String {
    let columns = cols(defs);
    let mut source = CollectedSource::new(columns, rows);
    let mut out = Vec::new();
    render_with_terminal(
        &mut source,
        Format::CHART,
        Style::Plain,
        options,
        terminal,
        &mut out,
    )
    .expect("chart render succeeded");
    String::from_utf8(out).expect("valid UTF-8 chart output")
}

fn render_chart_err(
    defs: &[(&str, &str)],
    rows: Vec<Row>,
    options: &FormatOptions,
) -> coordinator_types::Error {
    let columns = cols(defs);
    let mut source = CollectedSource::new(columns, rows);
    let mut out = Vec::new();
    render(&mut source, Format::CHART, Style::Plain, options, &mut out)
        .expect_err("expected chart error")
}

fn text_opts(color: ChartColor) -> FormatOptions {
    FormatOptions {
        chart_render: ChartRender::Text,
        chart_color: color,
        chart_text_cols: 64,
        chart_text_rows: 16,
        ..FormatOptions::default()
    }
}

fn svg_opts() -> FormatOptions {
    FormatOptions {
        chart_render: ChartRender::Svg,
        ..FormatOptions::default()
    }
}

fn assert_svg_invariants(svg: &str) {
    assert!(
        svg.starts_with("<svg "),
        "SVG must start with <svg, got: {}",
        &svg[..svg.len().min(80)]
    );
    assert!(
        svg.trim_end().ends_with("</svg>"),
        "SVG must end with </svg>"
    );
    assert!(
        !svg.to_ascii_lowercase().contains("<script"),
        "SVG must never contain <script>"
    );
    assert!(
        svg.contains("@media (prefers-color-scheme: dark)"),
        "SVG must embed light/dark media query stylesheet"
    );
    assert!(!svg.contains("NaN"), "SVG must never emit NaN coordinates");
}

/* -------------------------------------------------------------------------- */
/* Format metadata, content_type_for, and writer lifecycle                    */
/* -------------------------------------------------------------------------- */

#[test]
fn format_registry_and_content_type_for_chart() {
    assert_eq!(Format::CHART.name(), "chart");
    assert!(Format::CHART.is_tty_friendly());
    assert_eq!(Format::from_name("chart").map(Format::name), Some("chart"));
    assert_eq!(Format::from_name("CHART").map(Format::name), Some("chart"));
    assert_eq!(Format::CHART.content_type(), "image/svg+xml; charset=UTF-8");

    let auto_opts = FormatOptions::default();
    assert_eq!(
        Format::CHART.content_type_for(&auto_opts),
        "image/svg+xml; charset=UTF-8"
    );
    assert_eq!(content_type_for(&auto_opts), "image/svg+xml; charset=UTF-8");

    let svg = FormatOptions {
        chart_render: ChartRender::Svg,
        ..FormatOptions::default()
    };
    assert_eq!(
        Format::CHART.content_type_for(&svg),
        "image/svg+xml; charset=UTF-8"
    );

    let text = FormatOptions {
        chart_render: ChartRender::Text,
        ..FormatOptions::default()
    };
    assert_eq!(
        Format::CHART.content_type_for(&text),
        "text/plain; charset=UTF-8"
    );
    // Non-chart formats keep their static content type.
    assert_eq!(
        Format::TSV.content_type_for(&text),
        Format::TSV.content_type()
    );
}

#[test]
fn render_auto_selects_text_for_terminal_and_svg_for_non_terminal() {
    let defs = &[("x", "Int64"), ("y", "Float64")];
    let rows = vec![
        vec![Value::Int64(1), Value::Float64(10.0)],
        vec![Value::Int64(2), Value::Float64(20.0)],
    ];
    let opts = FormatOptions::default();

    let svg_out = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert_svg_invariants(&svg_out);

    let tty = TerminalContext {
        is_terminal: true,
        cols: Some(60),
        rows: Some(24),
    };
    let text_out = render_chart(defs, rows.clone(), &opts, tty);
    assert!(!text_out.starts_with("<svg"));
    assert!(text_out.contains("\x1b[38;2;"), "auto color on TTY");

    // Style::Bold through `render` maps to is_terminal = true.
    let columns = cols(defs);
    let mut source = CollectedSource::new(columns, rows);
    let mut bold_bytes = Vec::new();
    render(
        &mut source,
        Format::CHART,
        Style::Bold,
        &opts,
        &mut bold_bytes,
    )
    .unwrap();
    let bold_str = String::from_utf8(bold_bytes).unwrap();
    assert!(!bold_str.starts_with("<svg"));
    assert!(bold_str.contains('└'));
}

#[test]
fn chart_writer_rejects_write_after_finish_and_double_finish() {
    let columns = cols(&[("v", "Int64")]);
    let rows = vec![vec![Value::Int64(42)]];
    let mut out = Vec::new();
    let mut writer = ChartWriter::new(&mut out, &svg_opts(), TerminalContext::default());
    writer
        .write_batch(OutputBatch::new(&columns, &rows).unwrap())
        .unwrap();
    writer.finish().unwrap();

    let second_finish = writer.finish().unwrap_err();
    assert_eq!(second_finish.error_code(), ErrorCode::InternalError);

    let late_batch = writer
        .write_batch(OutputBatch::new(&columns, &rows).unwrap())
        .unwrap_err();
    assert_eq!(late_batch.error_code(), ErrorCode::InternalError);
}

/* -------------------------------------------------------------------------- */
/* Auto type inference                                                        */
/* -------------------------------------------------------------------------- */

#[test]
fn auto_infers_line_for_date_and_datetime_axes() {
    // Date (date-only)
    let date_model = collect_model(
        &[("d", "Date"), ("v", "Float64")],
        vec![
            vec![Value::UInt64(20_002), Value::Float64(30.0)],
            vec![Value::UInt64(20_000), Value::Float64(10.0)],
            vec![Value::UInt64(20_001), Value::Float64(20.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert_eq!(date_model.resolved_kind(), ResolvedKind::Line);
    let ChartContent::Standard(date_std) = date_model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(date_std.x_kind, XAxisKind::Time { date_only: true });
    // Line chart sorts out-of-order time points by X.
    assert!(date_std.series[0].points[0].0 < date_std.series[0].points[1].0);
    assert!(date_std.series[0].points[1].0 < date_std.series[0].points[2].0);

    // DateTime64(3) (with sub-day precision)
    let dt_model = collect_model(
        &[("ts", "DateTime64(3)"), ("v", "Int64")],
        vec![
            vec![Value::Int64(1_700_000_000_000), Value::Int64(5)],
            vec![Value::Int64(1_700_000_060_000), Value::Int64(8)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert_eq!(dt_model.resolved_kind(), ResolvedKind::Line);
    let ChartContent::Standard(dt_std) = dt_model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(dt_std.x_kind, XAxisKind::Time { date_only: false });
}

#[test]
fn auto_infers_bar_for_category_line_for_sorted_numeric_and_scatter_for_unsorted() {
    // Category -> Bar
    let bar_model = collect_model(
        &[("region", "String"), ("sales", "Float64")],
        vec![
            vec![Value::string("north"), Value::Float64(12.0)],
            vec![Value::string("south"), Value::Float64(18.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert_eq!(bar_model.resolved_kind(), ResolvedKind::Bar);
    let ChartContent::Standard(bar_std) = bar_model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(bar_std.x_kind, XAxisKind::Category);
    assert_eq!(bar_std.categories, vec!["north", "south"]);

    // Sorted numeric -> Line
    let line_model = collect_model(
        &[("x", "Int64"), ("y", "Float64")],
        vec![
            vec![Value::Int64(1), Value::Float64(5.0)],
            vec![Value::Int64(2), Value::Float64(15.0)],
            vec![Value::Int64(2), Value::Float64(17.0)],
            vec![Value::Int64(5), Value::Float64(25.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert_eq!(line_model.resolved_kind(), ResolvedKind::Line);

    // Unsorted numeric -> Scatter
    let scatter_model = collect_model(
        &[("x", "Float64"), ("y", "Float64")],
        vec![
            vec![Value::Float64(10.0), Value::Float64(1.0)],
            vec![Value::Float64(2.0), Value::Float64(9.0)],
            vec![Value::Float64(7.0), Value::Float64(4.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert_eq!(scatter_model.resolved_kind(), ResolvedKind::Scatter);
}

/* -------------------------------------------------------------------------- */
/* Single-column numeric input (implicit row numbers 1..N across batches)     */
/* -------------------------------------------------------------------------- */

#[test]
fn single_column_numeric_uses_one_based_row_numbers_across_batches() {
    let columns = cols(&[("metric", "UInt64")]);
    let mut collector = ChartCollector::new(&columns, &FormatOptions::default()).unwrap();
    collector
        .push_batch(
            OutputBatch::new(
                &columns,
                &[vec![Value::UInt64(10)], vec![Value::UInt64(20)]],
            )
            .unwrap(),
        )
        .unwrap();
    collector
        .push_batch(
            OutputBatch::new(
                &columns,
                &[vec![Value::UInt64(30)], vec![Value::UInt64(40)]],
            )
            .unwrap(),
        )
        .unwrap();

    let model = collector.finish().unwrap().unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::Line);
    let ChartContent::Standard(std) = model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(std.x_kind, XAxisKind::Numeric);
    assert_eq!(std.x_label, "");
    assert_eq!(std.y_label, "metric");
    assert_eq!(
        std.series[0].points,
        vec![(1.0, 10.0), (2.0, 20.0), (3.0, 30.0), (4.0, 40.0)]
    );
}

/* -------------------------------------------------------------------------- */
/* Multi-series wide form, long form, and explicit column settings            */
/* -------------------------------------------------------------------------- */

#[test]
fn multi_series_wide_form_and_long_form_auto_and_explicit() {
    // Wide form: x + multiple numeric Y columns.
    let wide = collect_model(
        &[("t", "Int64"), ("cpu", "Float64"), ("mem", "Float64")],
        vec![
            vec![Value::Int64(1), Value::Float64(20.0), Value::Float64(40.0)],
            vec![Value::Int64(2), Value::Float64(35.0), Value::Float64(45.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert!(wide.show_legend);
    let ChartContent::Standard(wide_std) = wide.content else {
        panic!("expected standard chart");
    };
    assert_eq!(wide_std.y_label, "");
    assert_eq!(wide_std.series.len(), 2);
    assert_eq!(wide_std.series[0].name, "cpu");
    assert_eq!(wide_std.series[1].name, "mem");

    // Long form (auto series inference): x + single non-numeric series + y.
    let long_auto = collect_model(
        &[("t", "Int64"), ("host", "String"), ("load", "Float64")],
        vec![
            vec![Value::Int64(1), Value::string("web1"), Value::Float64(0.5)],
            vec![Value::Int64(1), Value::string("web2"), Value::Float64(1.2)],
            vec![Value::Int64(2), Value::string("web1"), Value::Float64(0.9)],
            vec![Value::Int64(2), Value::string("web2"), Value::Float64(1.5)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert!(long_auto.show_legend);
    let ChartContent::Standard(long_std) = long_auto.content else {
        panic!("expected standard chart");
    };
    assert_eq!(long_std.series.len(), 2);
    assert_eq!(long_std.series[0].name, "web1");
    assert_eq!(long_std.series[1].name, "web2");
    assert_eq!(long_std.series[0].points, vec![(1.0, 0.5), (2.0, 0.9)]);

    // Long form with explicit chart_series_column disambiguating multiple non-numeric columns.
    let opts = FormatOptions {
        chart_x_column: "day".to_owned(),
        chart_y_columns: "rev".to_owned(),
        chart_series_column: "env".to_owned(),
        chart_heading: "Revenue by Env".to_owned(),
        ..FormatOptions::default()
    };
    let long_explicit = collect_model(
        &[
            ("note", "String"),
            ("env", "String"),
            ("rev", "Float64"),
            ("day", "Int64"),
        ],
        vec![
            vec![
                Value::string("n1"),
                Value::string("prod"),
                Value::Float64(100.0),
                Value::Int64(1),
            ],
            vec![
                Value::string("n2"),
                Value::string("staging"),
                Value::Float64(25.0),
                Value::Int64(1),
            ],
            vec![
                Value::string("n3"),
                Value::string("prod"),
                Value::Float64(120.0),
                Value::Int64(2),
            ],
        ],
        &opts,
    )
    .unwrap();
    assert_eq!(long_explicit.heading, "Revenue by Env");
    assert!(long_explicit.show_legend);
    let ChartContent::Standard(exp_std) = long_explicit.content else {
        panic!("expected standard chart");
    };
    assert_eq!(exp_std.x_label, "day");
    assert_eq!(exp_std.y_label, "rev");
    assert_eq!(exp_std.series[0].name, "prod");
    assert_eq!(exp_std.series[1].name, "staging");
}

#[test]
fn explicit_column_and_heading_settings_render_in_text_and_svg() {
    let defs = &[
        ("ignored", "Int64"),
        ("score", "Float64"),
        ("bonus", "Float64"),
        ("player", "String"),
    ];
    let rows = vec![
        vec![
            Value::Int64(999),
            Value::Float64(80.0),
            Value::Float64(15.0),
            Value::string("Ada"),
        ],
        vec![
            Value::Int64(998),
            Value::Float64(95.0),
            Value::Float64(10.0),
            Value::string("Grace"),
        ],
    ];
    let mut opts = FormatOptions {
        chart_x_column: "player".to_owned(),
        chart_y_columns: "score, bonus".to_owned(),
        chart_heading: "Leaderboard".to_owned(),
        chart_render: ChartRender::Text,
        chart_color: ChartColor::Off,
        ..FormatOptions::default()
    };
    let text = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text.contains("Leaderboard"));
    assert!(text.contains("Ada"));
    assert!(text.contains("Grace"));
    assert!(text.contains("score"));
    assert!(text.contains("bonus"));
    assert!(!text.contains("999"));

    opts.chart_render = ChartRender::Svg;
    let svg = render_chart(defs, rows, &opts, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("Leaderboard"));
    assert!(svg.contains("Ada"));
    assert!(svg.contains("Grace"));
    assert!(svg.contains("class=\"k0\""));
    assert!(svg.contains("class=\"k1\""));
}

/* -------------------------------------------------------------------------- */
/* Schema validation and error code assertions                                */
/* -------------------------------------------------------------------------- */

#[test]
fn ambiguous_role_and_unknown_column_errors_return_invalid_argument() {
    // Ambiguous non-numeric columns in standard chart.
    let err = render_chart_err(
        &[
            ("x", "Int64"),
            ("s1", "String"),
            ("s2", "String"),
            ("y", "Float64"),
        ],
        vec![vec![
            Value::Int64(1),
            Value::string("a"),
            Value::string("b"),
            Value::Float64(1.0),
        ]],
        &FormatOptions::default(),
    );
    assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

    // Ambiguous non-numeric columns in heatmap.
    let hm_opts = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        ..FormatOptions::default()
    };
    let hm_err = render_chart_err(
        &[
            ("x", "Int64"),
            ("y", "Int64"),
            ("s1", "String"),
            ("s2", "String"),
        ],
        vec![],
        &hm_opts,
    );
    assert_eq!(hm_err.error_code(), ErrorCode::InvalidArgument);

    // Unknown column in each explicit column setting.
    for (setting_name, opts) in [
        (
            "chart_x_column",
            FormatOptions {
                chart_x_column: "missing_x".to_owned(),
                ..FormatOptions::default()
            },
        ),
        (
            "chart_y_columns",
            FormatOptions {
                chart_y_columns: "missing_y".to_owned(),
                ..FormatOptions::default()
            },
        ),
        (
            "chart_series_column",
            FormatOptions {
                chart_series_column: "missing_s".to_owned(),
                ..FormatOptions::default()
            },
        ),
        (
            "chart_value_columns",
            FormatOptions {
                chart_kind: ChartKind::Heatmap,
                chart_value_columns: "missing_v".to_owned(),
                ..FormatOptions::default()
            },
        ),
    ] {
        let err = render_chart_err(
            &[("x", "Int64"), ("y", "Float64")],
            vec![vec![Value::Int64(1), Value::Float64(2.0)]],
            &opts,
        );
        assert_eq!(
            err.error_code(),
            ErrorCode::InvalidArgument,
            "unknown column in {setting_name}"
        );
    }

    // chart_value_columns on non-heatmap chart.
    let val_on_line = render_chart_err(
        &[("x", "Int64"), ("y", "Float64")],
        vec![vec![Value::Int64(1), Value::Float64(2.0)]],
        &FormatOptions {
            chart_kind: ChartKind::Line,
            chart_value_columns: "y".to_owned(),
            ..FormatOptions::default()
        },
    );
    assert_eq!(val_on_line.error_code(), ErrorCode::InvalidArgument);
}

/* -------------------------------------------------------------------------- */
/* NULL, NaN, Inf, extreme magnitudes, and empty-Y row skipping               */
/* -------------------------------------------------------------------------- */

#[test]
fn skips_null_nan_inf_and_extreme_values_on_numeric_and_time_axes() {
    let model = collect_model(
        &[("x", "Nullable(Float64)"), ("y", "Nullable(Float64)")],
        vec![
            vec![Value::Null, Value::Float64(1.0)],
            vec![Value::Float64(f64::NAN), Value::Float64(2.0)],
            vec![Value::Float64(f64::INFINITY), Value::Float64(3.0)],
            vec![Value::Float64(f64::NEG_INFINITY), Value::Float64(4.0)],
            vec![Value::Float64(1e301), Value::Float64(5.0)],
            vec![Value::Float64(-1e305), Value::Float64(6.0)],
            vec![Value::Float64(1.0), Value::Null],
            vec![Value::Float64(2.0), Value::Float64(f64::NAN)],
            vec![Value::Float64(3.0), Value::Float64(f64::INFINITY)],
            vec![Value::Float64(4.0), Value::Float64(1e301)],
            vec![Value::Float64(5.0), Value::Float64(10.0)],
            vec![Value::Float64(6.0), Value::Float64(20.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    let ChartContent::Standard(std) = model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(std.series[0].points, vec![(5.0, 10.0), (6.0, 20.0)]);

    // NULL on time axis is also skipped.
    let time_model = collect_model(
        &[("d", "Nullable(Date)"), ("v", "Int64")],
        vec![
            vec![Value::Null, Value::Int64(99)],
            vec![Value::UInt64(20_000), Value::Int64(7)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    let ChartContent::Standard(time_std) = time_model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(time_std.series[0].points.len(), 1);
    assert_eq!(time_std.series[0].points[0].1, 7.0);
}

#[test]
fn category_axis_keeps_null_as_own_category_and_row_without_valid_y_adds_nothing() {
    let model = collect_model(
        &[
            ("cat", "Nullable(String)"),
            ("grp", "String"),
            ("v", "Nullable(Float64)"),
        ],
        vec![
            // No valid Y: must NOT create category "ghost_cat" or series "ghost_series".
            vec![
                Value::string("ghost_cat"),
                Value::string("ghost_series"),
                Value::Null,
            ],
            vec![
                Value::string("ghost_cat_2"),
                Value::string("ghost_series_2"),
                Value::Float64(f64::NAN),
            ],
            vec![Value::Null, Value::string("real"), Value::Float64(15.0)],
            vec![
                Value::string("alpha"),
                Value::string("real"),
                Value::Float64(25.0),
            ],
            vec![Value::Null, Value::string("real"), Value::Float64(5.0)],
        ],
        &FormatOptions::default(),
    )
    .unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::Bar);
    let ChartContent::Standard(std) = model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(std.categories, vec!["NULL", "alpha"]);
    assert_eq!(std.series.len(), 1);
    assert_eq!(std.series[0].name, "real");
    // NULL category summed: 15 + 5 = 20; alpha = 25.
    assert_eq!(std.series[0].points, vec![(0.0, 20.0), (1.0, 25.0)]);
}

/* -------------------------------------------------------------------------- */
/* Core chart kinds in Unicode text, ANSI color on/off, and SVG               */
/* -------------------------------------------------------------------------- */

#[test]
fn core_chart_kinds_render_in_unicode_color_and_svg() {
    struct ChartRenderCase {
        label: &'static str,
        kind: ChartKind,
        defs: Vec<(&'static str, &'static str)>,
        rows: Vec<Row>,
    }

    let cases = [
        ChartRenderCase {
            label: "line",
            kind: ChartKind::Line,
            defs: vec![("x", "Int64"), ("y1", "Float64"), ("y2", "Float64")],
            rows: vec![
                vec![Value::Int64(1), Value::Float64(10.0), Value::Float64(25.0)],
                vec![Value::Int64(2), Value::Float64(30.0), Value::Float64(15.0)],
                vec![Value::Int64(3), Value::Float64(20.0), Value::Float64(40.0)],
            ],
        },
        ChartRenderCase {
            label: "bar_category",
            kind: ChartKind::Bar,
            defs: vec![("cat", "String"), ("v", "Float64")],
            rows: vec![
                vec![Value::string("one"), Value::Float64(10.0)],
                vec![Value::string("two"), Value::Float64(25.0)],
                vec![Value::string("three"), Value::Float64(-5.0)],
            ],
        },
        ChartRenderCase {
            label: "bar_numeric",
            kind: ChartKind::Bar,
            defs: vec![("bucket", "Int64"), ("a", "Float64"), ("b", "Float64")],
            rows: vec![
                vec![Value::Int64(1), Value::Float64(10.0), Value::Float64(12.0)],
                vec![Value::Int64(2), Value::Float64(20.0), Value::Float64(8.0)],
            ],
        },
        ChartRenderCase {
            label: "scatter",
            kind: ChartKind::Scatter,
            defs: vec![("x", "Float64"), ("y", "Float64")],
            rows: vec![
                vec![Value::Float64(5.0), Value::Float64(10.0)],
                vec![Value::Float64(1.0), Value::Float64(40.0)],
                vec![Value::Float64(9.0), Value::Float64(20.0)],
                vec![Value::Float64(3.0), Value::Float64(30.0)],
            ],
        },
        ChartRenderCase {
            label: "heatmap",
            kind: ChartKind::Heatmap,
            defs: vec![("x", "Int64"), ("y", "Int64")],
            rows: vec![
                vec![Value::Int64(1), Value::Int64(1)],
                vec![Value::Int64(1), Value::Int64(1)],
                vec![Value::Int64(2), Value::Int64(3)],
                vec![Value::Int64(4), Value::Int64(2)],
            ],
        },
    ];

    for ChartRenderCase {
        label,
        kind,
        defs,
        rows,
    } in cases
    {
        // Unicode text, color off
        let mut uni_off = text_opts(ChartColor::Off);
        uni_off.chart_kind = kind;
        let out_uni_off = render_chart(&defs, rows.clone(), &uni_off, TerminalContext::default());
        assert!(!out_uni_off.is_empty(), "{label} unicode off");
        assert!(
            !out_uni_off.contains("\x1b["),
            "{label} color off must not emit ANSI escapes"
        );

        // Unicode text, color on
        let mut uni_on = text_opts(ChartColor::On);
        uni_on.chart_kind = kind;
        let out_uni_on = render_chart(&defs, rows.clone(), &uni_on, TerminalContext::default());
        assert!(
            out_uni_on.contains("\x1b[38;2;") || out_uni_on.contains("\x1b[48;2;"),
            "{label} color on must emit 24-bit ANSI color"
        );
        assert!(
            out_uni_on.contains("\x1b[0m"),
            "{label} color on must reset ANSI attributes"
        );

        // SVG
        let mut svg_o = svg_opts();
        svg_o.chart_kind = kind;
        let out_svg = render_chart(&defs, rows, &svg_o, TerminalContext::default());
        assert_svg_invariants(&out_svg);
        assert!(
            out_svg.contains("<title>"),
            "{label} SVG must contain <title> tooltips"
        );
    }
}

/* -------------------------------------------------------------------------- */
/* SVG invariants & XML escaping                                              */
/* -------------------------------------------------------------------------- */

#[test]
fn svg_invariants_classes_tooltips_and_xml_escaping() {
    let defs = &[("cat", "String"), ("grp", "String"), ("val", "Float64")];
    let rows = vec![
        vec![
            Value::string("a < b & \"c\" 'd' > e"),
            Value::string("<script>x</script>"),
            Value::Float64(12.5),
        ],
        vec![
            Value::string("a < b & \"c\" 'd' > e"),
            Value::string("S&\"2\""),
            Value::Float64(7.5),
        ],
    ];
    let opts = FormatOptions {
        chart_kind: ChartKind::Bar,
        chart_render: ChartRender::Svg,
        chart_heading: "Heading <&>\"' <script>bad()</script>".to_owned(),
        ..FormatOptions::default()
    };

    let svg = render_chart(defs, rows, &opts, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("class=\"m0\""));
    assert!(svg.contains("class=\"m1\""));
    assert!(svg.contains("class=\"k0\""));
    assert!(svg.contains("class=\"k1\""));
    assert!(svg.contains("<title>"));
    assert!(svg.contains("Heading &lt;&amp;&gt;&quot;&apos; &lt;script&gt;bad()&lt;/script&gt;"));
    assert!(svg.contains("&lt;script&gt;x&lt;/script&gt;"));
    assert!(svg.contains("a &lt; b &amp; &quot;c&quot; &apos;d&apos; &gt; e"));
}

/* -------------------------------------------------------------------------- */
/* Braille blank character U+2800 on line & scatter plots                     */
/* -------------------------------------------------------------------------- */

#[test]
fn unicode_line_and_scatter_use_braille_blank_before_braille_glyphs() {
    for kind in [ChartKind::Line, ChartKind::Scatter] {
        let mut opts = text_opts(ChartColor::Off);
        opts.chart_kind = kind;
        let defs = &[("x", "Float64"), ("y", "Float64")];
        // Points positioned away from the left edge so leading plot cells are blank.
        let rows = vec![
            vec![Value::Float64(0.0), Value::Float64(0.0)],
            vec![Value::Float64(10.0), Value::Float64(100.0)],
        ];
        let rendered = render_chart(defs, rows, &opts, TerminalContext::default());
        let braille_lines: Vec<&str> = rendered
            .lines()
            .filter(|line| line.chars().any(|c| ('\u{2801}'..='\u{28FF}').contains(&c)))
            .collect();
        assert!(
            !braille_lines.is_empty(),
            "{kind:?} must emit Braille glyphs"
        );
        assert!(
            braille_lines.iter().any(|line| line.contains('\u{2800}')),
            "{kind:?} must pad empty cells before Braille glyphs with U+2800"
        );
        // On every plot row with Braille dots, no ASCII space appears after the Y axis glyph (`│` or `┤`).
        for line in braille_lines {
            let plot_part = line
                .split_once('│')
                .or_else(|| line.split_once('┤'))
                .map(|(_, right)| right)
                .expect("plot line has Y axis border");
            assert!(
                !plot_part.contains(' '),
                "{kind:?} plot row must use U+2800 instead of ASCII space before Braille: {line:?}"
            );
        }
    }
}

/* -------------------------------------------------------------------------- */
/* Heatmap variants, negative value error, and chart_bins                     */
/* -------------------------------------------------------------------------- */

#[test]
fn heatmap_one_d_stripe_and_two_d_density() {
    // 1D stripe (single numeric column -> row density along X)
    let hm_opts = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        chart_render: ChartRender::Svg,
        ..FormatOptions::default()
    };
    let stripe_model = collect_model(
        &[("x", "Float64")],
        vec![
            vec![Value::Float64(1.0)],
            vec![Value::Float64(1.0)],
            vec![Value::Float64(5.0)],
        ],
        &hm_opts,
    )
    .unwrap();
    assert_eq!(stripe_model.resolved_kind(), ResolvedKind::Heatmap);
    let ChartContent::Heatmap(ref stripe) = stripe_model.content else {
        panic!("expected heatmap");
    };
    assert_eq!(stripe.y_axis, HeatmapYAxis::SingleStripe);
    assert_eq!(stripe.value_label, "count");
    let stripe_svg = render_chart(
        &[("x", "Float64")],
        vec![
            vec![Value::Float64(1.0)],
            vec![Value::Float64(1.0)],
            vec![Value::Float64(5.0)],
        ],
        &hm_opts,
        TerminalContext::default(),
    );
    assert_svg_invariants(&stripe_svg);
    assert!(stripe_svg.contains("hm-grad"));

    // 2D density (X numeric + Y numeric, no value column)
    let d2_model = collect_model(
        &[("x", "Int64"), ("y", "Int64")],
        vec![
            vec![Value::Int64(0), Value::Int64(0)],
            vec![Value::Int64(0), Value::Int64(0)],
            vec![Value::Int64(1), Value::Int64(2)],
        ],
        &hm_opts,
    )
    .unwrap();
    let ChartContent::Heatmap(d2) = d2_model.content else {
        panic!("expected heatmap");
    };
    assert!(matches!(d2.y_axis, HeatmapYAxis::Numeric { .. }));
    assert_eq!(d2.value_label, "count");
    let binned = d2.bin(10, 10);
    assert_eq!(binned.max_cell_total, 2.0);
}

#[test]
fn heatmap_two_d_value_sum_and_multi_value_color_mix() {
    let hm_opts = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        chart_render: ChartRender::Svg,
        ..FormatOptions::default()
    };

    // 2D value sum (X + Y + single value column)
    let sum_model = collect_model(
        &[("x", "Int64"), ("y", "Int64"), ("weight", "Float64")],
        vec![
            vec![Value::Int64(1), Value::Int64(1), Value::Float64(3.0)],
            vec![Value::Int64(1), Value::Int64(1), Value::Float64(7.0)],
            vec![Value::Int64(2), Value::Int64(2), Value::Float64(4.0)],
        ],
        &hm_opts,
    )
    .unwrap();
    let ChartContent::Heatmap(sum_hm) = sum_model.content else {
        panic!("expected heatmap");
    };
    assert_eq!(sum_hm.value_label, "weight");
    let sum_binned = sum_hm.bin(10, 10);
    assert_eq!(sum_binned.max_cell_total, 10.0);

    // 2D multi-value color mix (X + Y + 2 numeric value columns)
    let defs = &[
        ("x", "Int64"),
        ("y", "Int64"),
        ("reads", "Float64"),
        ("writes", "Float64"),
    ];
    let rows = vec![
        vec![
            Value::Int64(1),
            Value::Int64(1),
            Value::Float64(6.0),
            Value::Float64(4.0),
        ],
        vec![
            Value::Int64(2),
            Value::Int64(2),
            Value::Float64(0.0),
            Value::Float64(10.0),
        ],
    ];
    let mix_model = collect_model(defs, rows.clone(), &hm_opts).unwrap();
    assert!(mix_model.show_legend);
    let ChartContent::Heatmap(mix_hm) = mix_model.content else {
        panic!("expected heatmap");
    };
    assert_eq!(mix_hm.series_names, vec!["reads", "writes"]);
    let mix_svg = render_chart(defs, rows, &hm_opts, TerminalContext::default());
    assert_svg_invariants(&mix_svg);
    assert!(mix_svg.contains("class=\"k0\""));
    assert!(mix_svg.contains("class=\"k1\""));
    assert!(mix_svg.contains("reads: 6, writes: 4 (total: 10)"));
}

#[test]
fn heatmap_two_d_category_density_mix_and_x_category_variants() {
    let hm_opts = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        chart_render: ChartRender::Svg,
        ..FormatOptions::default()
    };

    // 2D numeric X + numeric Y + category series column -> category density mix.
    let mix_defs = &[("x", "Int64"), ("y", "Int64"), ("kind", "String")];
    let mix_rows = vec![
        vec![Value::Int64(1), Value::Int64(1), Value::string("ok")],
        vec![Value::Int64(1), Value::Int64(1), Value::string("err")],
        vec![Value::Int64(2), Value::Int64(2), Value::string("ok")],
    ];
    let mix_model = collect_model(mix_defs, mix_rows.clone(), &hm_opts).unwrap();
    assert!(mix_model.show_legend);
    let ChartContent::Heatmap(mix_hm) = mix_model.content else {
        panic!("expected heatmap");
    };
    assert_eq!(mix_hm.series_names, vec!["ok", "err"]);
    let mix_svg = render_chart(mix_defs, mix_rows, &hm_opts, TerminalContext::default());
    assert_svg_invariants(&mix_svg);
    assert!(mix_svg.contains("ok: 1, err: 1 (total: 2)"));

    // X + category density (X numeric + Y string).
    let xcat_defs = &[("hour", "Int64"), ("host", "String")];
    let xcat_rows = vec![
        vec![Value::Int64(0), Value::string("web-a")],
        vec![Value::Int64(0), Value::string("web-a")],
        vec![Value::Int64(1), Value::string("web-b")],
    ];
    let xcat_model = collect_model(xcat_defs, xcat_rows.clone(), &hm_opts).unwrap();
    let ChartContent::Heatmap(xcat_hm) = xcat_model.content else {
        panic!("expected heatmap");
    };
    assert_eq!(
        xcat_hm.y_axis,
        HeatmapYAxis::Category {
            label: "host".to_owned(),
            categories: vec!["web-a".to_owned(), "web-b".to_owned()],
        }
    );
    assert_eq!(xcat_hm.value_label, "count");
    let xcat_svg = render_chart(xcat_defs, xcat_rows, &hm_opts, TerminalContext::default());
    assert_svg_invariants(&xcat_svg);
    assert!(xcat_svg.contains("web-a"));
    assert!(xcat_svg.contains("web-b"));

    // X + category + value sum (X numeric + Y string + value numeric).
    let xcat_val_defs = &[("hour", "Int64"), ("host", "String"), ("ms", "Float64")];
    let xcat_val_rows = vec![
        vec![
            Value::Int64(0),
            Value::string("web-a"),
            Value::Float64(12.0),
        ],
        vec![Value::Int64(0), Value::string("web-a"), Value::Float64(8.0)],
        vec![Value::Int64(1), Value::string("web-b"), Value::Float64(5.0)],
    ];
    let xcat_val_model = collect_model(xcat_val_defs, xcat_val_rows, &hm_opts).unwrap();
    let ChartContent::Heatmap(xcat_val_hm) = xcat_val_model.content else {
        panic!("expected heatmap");
    };
    assert_eq!(xcat_val_hm.value_label, "ms");
    assert_eq!(xcat_val_hm.bin(10, 10).max_cell_total, 20.0);
}

#[test]
fn heatmap_rejects_negative_values_and_honors_chart_bins() {
    let hm_opts = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        ..FormatOptions::default()
    };
    let err = render_chart_err(
        &[("x", "Int64"), ("y", "Int64"), ("v", "Float64")],
        vec![vec![
            Value::Int64(1),
            Value::Int64(2),
            Value::Float64(-0.01),
        ]],
        &hm_opts,
    );
    assert_eq!(err.error_code(), ErrorCode::InvalidArgument);

    // chart_bins bounds tile counts in rendered SVG and text.
    let defs = &[("x", "Float64"), ("y", "Float64")];
    let rows: Vec<Row> = (0..100)
        .map(|i| {
            vec![
                Value::Float64(i as f64 * 0.37),
                Value::Float64((i % 25) as f64 * 0.41),
            ]
        })
        .collect();
    let coarse = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        chart_render: ChartRender::Svg,
        chart_bins: 4,
        ..FormatOptions::default()
    };
    let fine = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        chart_render: ChartRender::Svg,
        chart_bins: 20,
        ..FormatOptions::default()
    };
    let coarse_svg = render_chart(defs, rows.clone(), &coarse, TerminalContext::default());
    let fine_svg = render_chart(defs, rows, &fine, TerminalContext::default());
    assert_svg_invariants(&coarse_svg);
    assert_svg_invariants(&fine_svg);
    let coarse_tiles = coarse_svg.matches("<rect class=\"h").count();
    let fine_tiles = fine_svg.matches("<rect class=\"h").count();
    assert!(
        coarse_tiles <= 16,
        "4x4 grid has at most 16 tiles, got {coarse_tiles}"
    );
    assert!(
        fine_tiles > coarse_tiles,
        "finer chart_bins should emit more tiles ({fine_tiles} vs {coarse_tiles})"
    );
}

/* -------------------------------------------------------------------------- */
/* Row limits and empty result handling                                       */
/* -------------------------------------------------------------------------- */

#[test]
fn max_chart_rows_enforces_limit_and_zero_means_unlimited() {
    let defs = &[("v", "Int64")];
    let rows: Vec<Row> = (1..=5).map(|i| vec![Value::Int64(i)]).collect();

    let limited = FormatOptions {
        max_chart_rows: 3,
        ..FormatOptions::default()
    };
    let err = render_chart_err(defs, rows.clone(), &limited);
    assert_eq!(err.error_code(), ErrorCode::SqlLimitExceeded);

    let unlimited = FormatOptions {
        max_chart_rows: 0,
        chart_render: ChartRender::Svg,
        ..FormatOptions::default()
    };
    let svg = render_chart(defs, rows, &unlimited, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("<polyline class=\"m0\""));
}

#[test]
fn empty_result_and_all_null_rows_render_cleanly() {
    let defs = &[("x", "Nullable(Float64)"), ("y", "Nullable(Float64)")];
    let all_null = vec![
        vec![Value::Null, Value::Float64(1.0)],
        vec![Value::Float64(1.0), Value::Null],
    ];

    for rows in [Vec::new(), all_null] {
        let text = render_chart(
            defs,
            rows.clone(),
            &text_opts(ChartColor::Off),
            TerminalContext::default(),
        );
        assert!(text.is_empty(), "empty text chart writes nothing");

        let svg = render_chart(defs, rows, &svg_opts(), TerminalContext::default());
        assert_svg_invariants(&svg);
        assert!(svg.contains("No data"));
    }
}

/* -------------------------------------------------------------------------- */
/* Size settings                                                              */
/* -------------------------------------------------------------------------- */

#[test]
fn size_settings_control_text_and_svg_dimensions() {
    let defs = &[("x", "Int64"), ("y", "Float64")];
    let rows: Vec<Row> = (1..=10)
        .map(|i| vec![Value::Int64(i), Value::Float64((i * 10) as f64)])
        .collect();

    let mut narrow_opts = text_opts(ChartColor::Off);
    narrow_opts.chart_text_cols = 30;
    narrow_opts.chart_text_rows = 10;
    let narrow = render_chart(defs, rows.clone(), &narrow_opts, TerminalContext::default());

    let mut wide_opts = text_opts(ChartColor::Off);
    wide_opts.chart_text_cols = 100;
    wide_opts.chart_text_rows = 24;
    let wide = render_chart(defs, rows.clone(), &wide_opts, TerminalContext::default());

    let narrow_max_len = narrow.lines().map(|l| l.chars().count()).max().unwrap_or(0);
    let wide_max_len = wide.lines().map(|l| l.chars().count()).max().unwrap_or(0);
    assert!(
        wide_max_len > narrow_max_len,
        "wider chart_text_cols should produce wider lines ({wide_max_len} vs {narrow_max_len})"
    );
    assert!(
        wide.lines().count() > narrow.lines().count(),
        "taller chart_text_rows should produce more lines"
    );

    let custom_svg = FormatOptions {
        chart_render: ChartRender::Svg,
        chart_svg_width: 640,
        chart_svg_height: 320,
        ..FormatOptions::default()
    };
    let svg = render_chart(defs, rows, &custom_svg, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("width=\"640\""));
    assert!(svg.contains("height=\"320\""));
    assert!(svg.contains("viewBox=\"0 0 640 320\""));
}

/* -------------------------------------------------------------------------- */
/* New chart kinds: area, stacked_bar, stacked_area, step                     */
/* -------------------------------------------------------------------------- */

#[test]
fn area_chart_renders_in_unicode_text_and_svg() {
    let defs = &[("hour", "Int64"), ("web", "Float64"), ("api", "Float64")];
    let rows = vec![
        vec![Value::Int64(0), Value::Float64(10.0), Value::Float64(5.0)],
        vec![Value::Int64(5), Value::Float64(80.0), Value::Float64(30.0)],
        vec![Value::Int64(10), Value::Float64(40.0), Value::Float64(60.0)],
    ];

    let mut opts = text_opts(ChartColor::Off);
    opts.chart_kind = ChartKind::Area;
    opts.chart_heading = "Traffic".to_owned();

    let model = collect_model(defs, rows.clone(), &opts).unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::Area);
    assert!(model.show_legend);

    let text_off = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_off.contains("Traffic"));
    assert!(text_off.contains("web"));
    assert!(text_off.contains("api"));
    assert!(text_off.contains('\u{28FF}'));
    assert!(!text_off.contains("\x1b["));

    opts.chart_color = ChartColor::On;
    let text_on = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_on.contains("\x1b[38;2;"));
    assert!(text_on.contains("\x1b[0m"));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::Area;
    s_opts.chart_heading = "Traffic".to_owned();
    let svg = render_chart(defs, rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("Traffic"));
    assert!(svg.contains("<polygon class=\"m0\" fill-opacity=\"0.24\""));
    assert!(svg.contains("<polygon class=\"m1\" fill-opacity=\"0.24\""));
    assert!(svg.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(svg.contains("<circle class=\"m0\""));
    assert!(svg.contains("<title>"));
}

#[test]
fn stacked_bar_horizontal_and_vertical_render_in_unicode_text_and_svg() {
    // Horizontal stacked bar (category X)
    let h_defs = &[("region", "String"), ("web", "Float64"), ("app", "Float64")];
    let h_rows = vec![
        vec![
            Value::string("North"),
            Value::Float64(60.0),
            Value::Float64(40.0),
        ],
        vec![
            Value::string("South"),
            Value::Float64(20.0),
            Value::Float64(30.0),
        ],
    ];

    let mut h_opts = text_opts(ChartColor::Off);
    h_opts.chart_kind = ChartKind::StackedBar;
    h_opts.chart_heading = "Channels".to_owned();

    let h_model = collect_model(h_defs, h_rows.clone(), &h_opts).unwrap();
    assert_eq!(h_model.resolved_kind(), ResolvedKind::StackedBar);
    let ChartContent::Standard(ref h_std) = h_model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(h_std.x_kind, XAxisKind::Category);
    assert_eq!(h_std.stacked_y_bounds(), Some((0.0, 100.0)));

    let h_text_off = render_chart(h_defs, h_rows.clone(), &h_opts, TerminalContext::default());
    assert!(h_text_off.contains("Channels"));
    assert!(h_text_off.contains("North"));
    assert!(h_text_off.contains("South"));
    assert!(h_text_off.contains("100"));
    assert!(h_text_off.contains("50"));
    assert!(h_text_off.contains('█'));
    assert!(h_text_off.contains('▓'));
    assert!(!h_text_off.contains("\x1b["));

    h_opts.chart_color = ChartColor::On;
    let h_text_on = render_chart(h_defs, h_rows.clone(), &h_opts, TerminalContext::default());
    assert!(h_text_on.contains("\x1b[38;2;"));
    assert!(h_text_on.contains("\x1b[0m"));

    let mut h_svg_opts = svg_opts();
    h_svg_opts.chart_kind = ChartKind::StackedBar;
    h_svg_opts.chart_heading = "Channels".to_owned();
    let h_svg = render_chart(h_defs, h_rows, &h_svg_opts, TerminalContext::default());
    assert_svg_invariants(&h_svg);
    assert!(h_svg.contains("<rect class=\"m0\""));
    assert!(h_svg.contains("<rect class=\"m1\""));
    assert!(h_svg.contains("<title>North, web: 60 (total: 100)</title>"));
    assert!(h_svg.contains("<title>South, app: 30 (total: 50)</title>"));

    // Vertical stacked bar (numeric X)
    let v_defs = &[("year", "Int64"), ("p1", "Float64"), ("p2", "Float64")];
    let v_rows = vec![
        vec![
            Value::Int64(2024),
            Value::Float64(30.0),
            Value::Float64(20.0),
        ],
        vec![
            Value::Int64(2025),
            Value::Float64(40.0),
            Value::Float64(10.0),
        ],
    ];

    let mut v_opts = text_opts(ChartColor::Off);
    v_opts.chart_kind = ChartKind::StackedBar;

    let v_model = collect_model(v_defs, v_rows.clone(), &v_opts).unwrap();
    assert_eq!(v_model.resolved_kind(), ResolvedKind::StackedBar);
    let ChartContent::Standard(ref v_std) = v_model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(v_std.x_kind, XAxisKind::Numeric);

    let v_text_off = render_chart(v_defs, v_rows.clone(), &v_opts, TerminalContext::default());
    assert!(v_text_off.contains("p1"));
    assert!(v_text_off.contains("p2"));
    assert!(v_text_off.contains('█'));
    assert!(v_text_off.contains('▓'));
    assert!(!v_text_off.contains("\x1b["));

    v_opts.chart_color = ChartColor::On;
    let v_text_on = render_chart(v_defs, v_rows.clone(), &v_opts, TerminalContext::default());
    assert!(v_text_on.contains("\x1b[38;2;"));
    assert!(v_text_on.contains("\x1b[0m"));

    let mut v_svg_opts = svg_opts();
    v_svg_opts.chart_kind = ChartKind::StackedBar;
    let v_svg = render_chart(v_defs, v_rows, &v_svg_opts, TerminalContext::default());
    assert_svg_invariants(&v_svg);
    assert!(v_svg.contains("<rect class=\"m0\""));
    assert!(v_svg.contains("<rect class=\"m1\""));
    assert!(v_svg.contains("<title>2024, p1: 30 (total: 50)</title>"));
    assert!(v_svg.contains("<title>2025, p2: 10 (total: 50)</title>"));
}

#[test]
fn stacked_area_renders_in_unicode_text_and_svg() {
    let defs = &[("day", "Int64"), ("free", "Float64"), ("pro", "Float64")];
    let rows = vec![
        vec![Value::Int64(1), Value::Float64(20.0), Value::Float64(10.0)],
        vec![Value::Int64(2), Value::Float64(30.0), Value::Float64(25.0)],
        vec![Value::Int64(3), Value::Float64(25.0), Value::Float64(45.0)],
    ];

    let mut opts = text_opts(ChartColor::Off);
    opts.chart_kind = ChartKind::StackedArea;
    opts.chart_heading = "Mix".to_owned();

    let model = collect_model(defs, rows.clone(), &opts).unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::StackedArea);
    let ChartContent::Standard(ref std) = model.content else {
        panic!("expected standard chart");
    };
    assert_eq!(std.stacked_y_bounds(), Some((0.0, 70.0)));

    let text_off = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_off.contains("Mix"));
    assert!(text_off.contains("free"));
    assert!(text_off.contains("pro"));
    assert!(text_off.contains('█'));
    assert!(text_off.contains('▓'));
    assert!(!text_off.contains("\x1b["));

    opts.chart_color = ChartColor::On;
    let text_on = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_on.contains("\x1b[38;2;"));
    assert!(text_on.contains("\x1b[0m"));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::StackedArea;
    s_opts.chart_heading = "Mix".to_owned();
    let svg = render_chart(defs, rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("<polygon class=\"m0\" fill-opacity=\"0.72\""));
    assert!(svg.contains("<polygon class=\"m1\" fill-opacity=\"0.72\""));
    assert!(svg.contains("<polyline class=\"m1\" fill=\"none\""));
    assert!(svg.contains("(total: 70)"));
}

#[test]
fn step_chart_single_and_multi_series_render_in_unicode_text_and_svg() {
    // Single series uses box-drawing staircase in Unicode text.
    let single_defs = &[("t", "Int64"), ("rate", "Float64")];
    let single_rows = vec![
        vec![Value::Int64(0), Value::Float64(10.0)],
        vec![Value::Int64(5), Value::Float64(50.0)],
        vec![Value::Int64(10), Value::Float64(20.0)],
    ];

    let mut opts = text_opts(ChartColor::Off);
    opts.chart_kind = ChartKind::Step;

    let model = collect_model(single_defs, single_rows.clone(), &opts).unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::Step);

    let text_off = render_chart(
        single_defs,
        single_rows.clone(),
        &opts,
        TerminalContext::default(),
    );
    assert!(text_off.contains('─'));
    assert!(text_off.contains('│'));
    assert!(text_off.chars().any(|c| matches!(c, '┌' | '┐' | '└' | '┘')));
    assert!(!text_off.contains("\x1b["));

    opts.chart_color = ChartColor::On;
    let text_on = render_chart(
        single_defs,
        single_rows.clone(),
        &opts,
        TerminalContext::default(),
    );
    assert!(text_on.contains("\x1b[38;2;"));
    assert!(text_on.contains("\x1b[0m"));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::Step;
    let svg = render_chart(
        single_defs,
        single_rows,
        &s_opts,
        TerminalContext::default(),
    );
    assert_svg_invariants(&svg);
    assert!(svg.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(svg.contains("<title>5: 50</title>"));

    // Multi-series uses Braille rendering in Unicode text and multiple polylines in SVG.
    let multi_defs = &[("t", "Int64"), ("a", "Float64"), ("b", "Float64")];
    let multi_rows = vec![
        vec![Value::Int64(0), Value::Float64(10.0), Value::Float64(30.0)],
        vec![Value::Int64(5), Value::Float64(40.0), Value::Float64(15.0)],
        vec![Value::Int64(10), Value::Float64(20.0), Value::Float64(50.0)],
    ];

    let mut m_opts = text_opts(ChartColor::Off);
    m_opts.chart_kind = ChartKind::Step;
    let multi_text = render_chart(
        multi_defs,
        multi_rows.clone(),
        &m_opts,
        TerminalContext::default(),
    );
    assert!(multi_text.contains('a'));
    assert!(multi_text.contains('b'));
    assert!(
        multi_text
            .chars()
            .any(|c| ('\u{2801}'..='\u{28FF}').contains(&c))
    );

    let multi_svg = render_chart(multi_defs, multi_rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&multi_svg);
    assert!(multi_svg.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(multi_svg.contains("<polyline class=\"m1\" fill=\"none\""));
}

/* -------------------------------------------------------------------------- */
/* New chart kinds: histogram, boxplot, candlestick, bubble                   */
/* -------------------------------------------------------------------------- */

#[test]
fn histogram_auto_and_explicit_chart_bins_render_in_unicode_text_and_svg() {
    // Auto bins (chart_bins = 0) on a single numeric column with NULL/NaN skipped.
    let auto_defs = &[("ms", "Nullable(Float64)")];
    let mut auto_rows: Vec<Row> = (1..=40).map(|i| vec![Value::Float64(i as f64)]).collect();
    auto_rows.push(vec![Value::Null]);
    auto_rows.push(vec![Value::Float64(f64::NAN)]);

    let mut auto_opts = text_opts(ChartColor::Off);
    auto_opts.chart_kind = ChartKind::Histogram;
    auto_opts.chart_heading = "Latency".to_owned();

    let auto_model = collect_model(auto_defs, auto_rows.clone(), &auto_opts).unwrap();
    assert_eq!(auto_model.resolved_kind(), ResolvedKind::Histogram);
    let ChartContent::Histogram(ref auto_hist) = auto_model.content else {
        panic!("expected histogram");
    };
    assert!(
        (5..=40).contains(&auto_hist.bins.len()),
        "auto histogram bins should be clamped to 5..=40, got {}",
        auto_hist.bins.len()
    );
    let total_count: u64 = auto_hist
        .bins
        .iter()
        .flat_map(|b| b.counts.iter().copied())
        .sum();
    assert_eq!(total_count, 40);

    let auto_text_off = render_chart(
        auto_defs,
        auto_rows.clone(),
        &auto_opts,
        TerminalContext::default(),
    );
    assert!(auto_text_off.contains("Latency"));
    assert!(auto_text_off.contains("count"));
    assert!(auto_text_off.contains("ms"));
    assert!(auto_text_off.chars().any(|c| ('▁'..='█').contains(&c)));
    assert!(!auto_text_off.contains("\x1b["));

    auto_opts.chart_color = ChartColor::On;
    let auto_text_on = render_chart(
        auto_defs,
        auto_rows.clone(),
        &auto_opts,
        TerminalContext::default(),
    );
    assert!(auto_text_on.contains("\x1b[38;2;"));
    assert!(auto_text_on.contains("\x1b[0m"));

    let mut auto_svg_opts = svg_opts();
    auto_svg_opts.chart_kind = ChartKind::Histogram;
    auto_svg_opts.chart_heading = "Latency".to_owned();
    let auto_svg = render_chart(
        auto_defs,
        auto_rows,
        &auto_svg_opts,
        TerminalContext::default(),
    );
    assert_svg_invariants(&auto_svg);
    assert!(auto_svg.contains("<rect class=\"m0\""));
    assert!(auto_svg.contains("<title>"));

    // Explicit chart_bins with series column.
    let exp_defs = &[("grp", "String"), ("latency", "Float64")];
    let exp_rows = vec![
        vec![Value::string("fast"), Value::Float64(5.0)],
        vec![Value::string("fast"), Value::Float64(15.0)],
        vec![Value::string("fast"), Value::Float64(25.0)],
        vec![Value::string("slow"), Value::Float64(35.0)],
        vec![Value::string("slow"), Value::Float64(45.0)],
        vec![Value::string("slow"), Value::Float64(55.0)],
    ];

    let mut exp_opts = text_opts(ChartColor::Off);
    exp_opts.chart_kind = ChartKind::Histogram;
    exp_opts.chart_series_column = "grp".to_owned();
    exp_opts.chart_bins = 5;

    let exp_model = collect_model(exp_defs, exp_rows.clone(), &exp_opts).unwrap();
    assert!(exp_model.show_legend);
    let ChartContent::Histogram(ref exp_hist) = exp_model.content else {
        panic!("expected histogram");
    };
    assert_eq!(exp_hist.bins.len(), 5);
    assert_eq!(exp_hist.series_names, vec!["fast", "slow"]);

    let exp_text = render_chart(
        exp_defs,
        exp_rows.clone(),
        &exp_opts,
        TerminalContext::default(),
    );
    assert!(exp_text.contains("fast"));
    assert!(exp_text.contains("slow"));
    assert!(exp_text.contains("count"));

    let mut exp_svg_opts = svg_opts();
    exp_svg_opts.chart_kind = ChartKind::Histogram;
    exp_svg_opts.chart_series_column = "grp".to_owned();
    exp_svg_opts.chart_bins = 5;
    let exp_svg = render_chart(
        exp_defs,
        exp_rows,
        &exp_svg_opts,
        TerminalContext::default(),
    );
    assert_svg_invariants(&exp_svg);
    assert!(exp_svg.contains("<rect class=\"m0\""));
    assert!(exp_svg.contains("<rect class=\"m1\""));
    assert!(exp_svg.contains("<rect class=\"k0\""));
    assert!(exp_svg.contains("<rect class=\"k1\""));
}

#[test]
fn boxplot_single_and_multi_group_render_in_unicode_text_and_svg() {
    // Single-group: single numeric column -> 1 box.
    let single_defs = &[("ms", "Float64")];
    let single_rows = vec![
        vec![Value::Float64(10.0)],
        vec![Value::Float64(20.0)],
        vec![Value::Float64(30.0)],
        vec![Value::Float64(40.0)],
        vec![Value::Float64(50.0)],
    ];

    let mut opts = text_opts(ChartColor::Off);
    opts.chart_kind = ChartKind::Boxplot;

    let single_model = collect_model(single_defs, single_rows.clone(), &opts).unwrap();
    assert_eq!(single_model.resolved_kind(), ResolvedKind::Boxplot);
    let ChartContent::Boxplot(ref single_bp) = single_model.content else {
        panic!("expected boxplot");
    };
    assert_eq!(single_bp.boxes.len(), 1);
    assert_eq!(single_bp.boxes[0].min, 10.0);
    assert_eq!(single_bp.boxes[0].q1, 20.0);
    assert_eq!(single_bp.boxes[0].median, 30.0);
    assert_eq!(single_bp.boxes[0].q3, 40.0);
    assert_eq!(single_bp.boxes[0].max, 50.0);
    assert_eq!(single_bp.boxes[0].count, 5);

    let single_text = render_chart(
        single_defs,
        single_rows.clone(),
        &opts,
        TerminalContext::default(),
    );
    assert!(single_text.contains("ms"));
    assert!(single_text.contains('├'));
    assert!(single_text.contains('┤'));
    assert!(single_text.contains('█'));
    assert!(single_text.contains('┃'));
    assert!(!single_text.contains("\x1b["));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::Boxplot;
    let single_svg = render_chart(
        single_defs,
        single_rows,
        &s_opts,
        TerminalContext::default(),
    );
    assert_svg_invariants(&single_svg);
    assert!(single_svg.contains("fill-opacity=\"0.35\""));
    assert!(single_svg.contains("box-median"));
    assert!(single_svg.contains("ms: min=10, Q1=20, median=30, Q3=40, max=50 (n=5)"));

    // Multi-group: category + numeric, including a single constant observation.
    let multi_defs = &[("service", "String"), ("ms", "Float64")];
    let multi_rows = vec![
        vec![Value::string("auth"), Value::Float64(10.0)],
        vec![Value::string("auth"), Value::Float64(25.0)],
        vec![Value::string("auth"), Value::Float64(40.0)],
        vec![Value::string("auth"), Value::Float64(60.0)],
        vec![Value::string("auth"), Value::Float64(90.0)],
        vec![Value::string("const"), Value::Float64(50.0)],
    ];

    let multi_text_off = render_chart(
        multi_defs,
        multi_rows.clone(),
        &opts,
        TerminalContext::default(),
    );
    assert!(multi_text_off.contains("auth"));
    assert!(multi_text_off.contains("const"));
    assert!(multi_text_off.contains('├'));
    assert!(multi_text_off.contains('┤'));
    assert!(multi_text_off.contains('█'));
    assert!(multi_text_off.contains('┃'));

    opts.chart_color = ChartColor::On;
    let multi_text_on = render_chart(
        multi_defs,
        multi_rows.clone(),
        &opts,
        TerminalContext::default(),
    );
    assert!(multi_text_on.contains("\x1b[38;2;"));
    assert!(multi_text_on.contains("\x1b[0m"));

    let multi_svg = render_chart(multi_defs, multi_rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&multi_svg);
    assert!(multi_svg.contains("auth: min=10, Q1=25, median=40, Q3=60, max=90 (n=5)"));
    assert!(multi_svg.contains("const: min=50, Q1=50, median=50, Q3=50, max=50 (n=1)"));
}

#[test]
fn candlestick_bullish_bearish_doji_render_in_unicode_text_and_svg() {
    let defs = &[
        ("day", "Int64"),
        ("open", "Float64"),
        ("high", "Float64"),
        ("low", "Float64"),
        ("close", "Float64"),
    ];
    let rows = vec![
        // Bullish (close > open)
        vec![
            Value::Int64(1),
            Value::Float64(100.0),
            Value::Float64(130.0),
            Value::Float64(90.0),
            Value::Float64(120.0),
        ],
        // Bearish (close < open)
        vec![
            Value::Int64(2),
            Value::Float64(120.0),
            Value::Float64(125.0),
            Value::Float64(85.0),
            Value::Float64(95.0),
        ],
        // Doji (close == open)
        vec![
            Value::Int64(3),
            Value::Float64(105.0),
            Value::Float64(115.0),
            Value::Float64(95.0),
            Value::Float64(105.0),
        ],
    ];

    let mut opts = text_opts(ChartColor::Off);
    opts.chart_kind = ChartKind::Candlestick;
    opts.chart_heading = "OHLC".to_owned();

    let model = collect_model(defs, rows.clone(), &opts).unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::Candlestick);

    let text_off = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_off.contains("OHLC"));
    assert!(text_off.contains('█'));
    assert!(text_off.contains('▓'));
    assert!(text_off.contains('─'));
    assert!(text_off.contains('│'));
    assert!(!text_off.contains("\x1b["));

    opts.chart_color = ChartColor::On;
    let text_on = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(
        text_on.contains("\x1b[38;2;46;160;67m"),
        "bullish green ANSI"
    );
    assert!(text_on.contains("\x1b[38;2;248;81;73m"), "bearish red ANSI");
    assert!(text_on.contains("\x1b[0m"));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::Candlestick;
    s_opts.chart_heading = "OHLC".to_owned();
    let svg = render_chart(defs, rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("--bull:#1a7f37"));
    assert!(svg.contains("--bear:#cf222e"));
    assert!(svg.contains("candle-bull"));
    assert!(svg.contains("candle-bear"));
    assert!(svg.contains("<title>1 | O: 100 H: 130 L: 90 C: 120</title>"));
    assert!(svg.contains("<title>2 | O: 120 H: 125 L: 85 C: 95</title>"));
    assert!(svg.contains("<title>3 | O: 105 H: 115 L: 95 C: 105</title>"));

    // 4-column implicit 1..N X form renders cleanly in both text and SVG.
    let four_defs = &[
        ("open", "Float64"),
        ("high", "Float64"),
        ("low", "Float64"),
        ("close", "Float64"),
    ];
    let four_rows = vec![
        vec![
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Float64(8.0),
            Value::Float64(14.0),
        ],
        vec![
            Value::Float64(14.0),
            Value::Float64(16.0),
            Value::Float64(9.0),
            Value::Float64(11.0),
        ],
    ];
    let four_svg = render_chart(four_defs, four_rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&four_svg);
    assert!(four_svg.contains("candle-bull"));
    assert!(four_svg.contains("candle-bear"));
}

#[test]
fn bubble_chart_renders_in_unicode_text_and_svg() {
    let defs = &[
        ("growth", "Float64"),
        ("margin", "Float64"),
        ("rev", "Float64"),
        ("segment", "String"),
    ];
    let rows = vec![
        vec![
            Value::Float64(1.0),
            Value::Float64(10.0),
            Value::Float64(0.0),
            Value::string("core"),
        ],
        vec![
            Value::Float64(5.0),
            Value::Float64(50.0),
            Value::Float64(50.0),
            Value::string("core"),
        ],
        vec![
            Value::Float64(10.0),
            Value::Float64(90.0),
            Value::Float64(100.0),
            Value::string("edge"),
        ],
    ];

    let mut opts = text_opts(ChartColor::Off);
    opts.chart_kind = ChartKind::Bubble;
    opts.chart_value_columns = "rev".to_owned();
    opts.chart_heading = "Markets".to_owned();

    let model = collect_model(defs, rows.clone(), &opts).unwrap();
    assert_eq!(model.resolved_kind(), ResolvedKind::Bubble);
    assert!(model.show_legend);
    let ChartContent::Bubble(ref bubble) = model.content else {
        panic!("expected bubble chart");
    };
    assert_eq!(bubble.size_label, "rev");
    assert_eq!(bubble.size_bounds(), Some((0.0, 100.0)));

    let text_off = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_off.contains("Markets"));
    assert!(text_off.contains("rev:"));
    assert!(text_off.contains("core"));
    assert!(text_off.contains("edge"));
    assert!(text_off.contains('·'));
    assert!(text_off.contains('●'));
    assert!(!text_off.contains("\x1b["));

    opts.chart_color = ChartColor::On;
    let text_on = render_chart(defs, rows.clone(), &opts, TerminalContext::default());
    assert!(text_on.contains("\x1b[38;2;"));
    assert!(text_on.contains("\x1b[0m"));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::Bubble;
    s_opts.chart_value_columns = "rev".to_owned();
    s_opts.chart_heading = "Markets".to_owned();
    let svg = render_chart(defs, rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&svg);
    assert!(svg.contains("<circle class=\"m0\" fill-opacity=\"0.55\""));
    assert!(svg.contains("<circle class=\"m1\" fill-opacity=\"0.55\""));
    assert!(svg.contains("<title>edge (10, 90) rev=100</title>"));
    assert!(svg.contains("r=\"24\""));
    assert!(svg.contains("r=\"3.5\""));
}

/* -------------------------------------------------------------------------- */
/* New chart kinds: pie, donut (including single-slice 100%), sparkline       */
/* -------------------------------------------------------------------------- */

#[test]
fn pie_and_donut_multi_slice_and_single_slice_render_in_unicode_text_and_svg() {
    let defs = &[("os", "String"), ("users", "Float64")];
    // Duplicate "Linux" labels must be summed: 35 + 25 = 60 (60%), macOS = 40 (40%).
    let rows = vec![
        vec![Value::string("Linux"), Value::Float64(35.0)],
        vec![Value::string("macOS"), Value::Float64(40.0)],
        vec![Value::string("Linux"), Value::Float64(25.0)],
    ];

    for (kind, is_donut) in [(ChartKind::Pie, false), (ChartKind::Donut, true)] {
        let mut t_opts = text_opts(ChartColor::Off);
        t_opts.chart_kind = kind;
        t_opts.chart_heading = "Share".to_owned();

        let model = collect_model(defs, rows.clone(), &t_opts).unwrap();
        assert_eq!(
            model.resolved_kind(),
            if is_donut {
                ResolvedKind::Donut
            } else {
                ResolvedKind::Pie
            }
        );

        let text_off = render_chart(defs, rows.clone(), &t_opts, TerminalContext::default());
        assert!(text_off.contains("Share"));
        assert!(text_off.contains("Linux"));
        assert!(text_off.contains("macOS"));
        assert!(text_off.contains("60.0%"));
        assert!(text_off.contains("40.0%"));
        assert!(text_off.contains("(60)"));
        assert!(!text_off.contains("\x1b["));
        if is_donut {
            assert!(text_off.contains("Total: 100"));
        } else {
            assert!(!text_off.contains("Total:"));
        }

        t_opts.chart_color = ChartColor::On;
        let text_on = render_chart(defs, rows.clone(), &t_opts, TerminalContext::default());
        assert!(text_on.contains("\x1b[38;2;"));
        assert!(text_on.contains("\x1b[0m"));

        let mut s_opts = svg_opts();
        s_opts.chart_kind = kind;
        s_opts.chart_heading = "Share".to_owned();
        let svg = render_chart(defs, rows.clone(), &s_opts, TerminalContext::default());
        assert_svg_invariants(&svg);
        assert!(svg.contains("<path class=\"m0\" d=\"M "));
        assert!(svg.contains("<title>Linux: 60 (60%)</title>"));
        assert!(svg.contains("<rect class=\"k1\""));
        assert!(svg.contains("macOS (40%)"));
        if is_donut {
            assert!(svg.contains("<text class=\"donut-total\""));
            assert!(svg.contains(">100</text>"));
            assert!(svg.contains(">users</text>"));
        }
    }

    // Single-slice 100% case for both pie and donut.
    let single_defs = &[("k", "String"), ("rev", "Float64")];
    let single_rows = vec![vec![Value::string("Only"), Value::Float64(250.0)]];

    let mut pie_t = text_opts(ChartColor::Off);
    pie_t.chart_kind = ChartKind::Pie;
    let pie_text = render_chart(
        single_defs,
        single_rows.clone(),
        &pie_t,
        TerminalContext::default(),
    );
    assert!(pie_text.contains("Only"));
    assert!(pie_text.contains("100.0%"));
    assert!(pie_text.contains("(250)"));

    let mut pie_s = svg_opts();
    pie_s.chart_kind = ChartKind::Pie;
    let pie_svg = render_chart(
        single_defs,
        single_rows.clone(),
        &pie_s,
        TerminalContext::default(),
    );
    assert_svg_invariants(&pie_svg);
    assert!(pie_svg.contains("<circle class=\"m0\""));
    assert!(pie_svg.contains("<title>Only: 250 (100%)</title>"));

    let mut donut_t = text_opts(ChartColor::Off);
    donut_t.chart_kind = ChartKind::Donut;
    let donut_text = render_chart(
        single_defs,
        single_rows.clone(),
        &donut_t,
        TerminalContext::default(),
    );
    assert!(donut_text.contains("Total: 250"));
    assert!(donut_text.contains("Only"));
    assert!(donut_text.contains("100.0%"));

    let mut donut_s = svg_opts();
    donut_s.chart_kind = ChartKind::Donut;
    let donut_svg = render_chart(
        single_defs,
        single_rows,
        &donut_s,
        TerminalContext::default(),
    );
    assert_svg_invariants(&donut_svg);
    assert!(donut_svg.contains("fill-rule=\"evenodd\""));
    assert!(donut_svg.contains("<text class=\"donut-total\""));
    assert!(donut_svg.contains(">250</text>"));
    assert!(donut_svg.contains(">rev</text>"));
    assert!(donut_svg.contains("<title>Only: 250 (100%)</title>"));
}

#[test]
fn sparkline_wide_and_long_form_render_in_unicode_text_and_svg() {
    // Wide form: (y1, y2) with a rising/falling series and a constant/flat series.
    let wide_defs = &[("cpu", "Float64"), ("flat", "Float64")];
    let wide_rows = vec![
        vec![Value::Float64(10.0), Value::Float64(7.0)],
        vec![Value::Float64(25.0), Value::Float64(7.0)],
        vec![Value::Float64(50.0), Value::Float64(7.0)],
        vec![Value::Float64(90.0), Value::Float64(7.0)],
        vec![Value::Float64(40.0), Value::Float64(7.0)],
    ];

    let mut t_opts = text_opts(ChartColor::Off);
    t_opts.chart_kind = ChartKind::Sparkline;
    t_opts.chart_heading = "Metrics".to_owned();

    let wide_model = collect_model(wide_defs, wide_rows.clone(), &t_opts).unwrap();
    assert_eq!(wide_model.resolved_kind(), ResolvedKind::Sparkline);
    let ChartContent::Sparkline(ref wide_sp) = wide_model.content else {
        panic!("expected sparkline");
    };
    assert_eq!(wide_sp.series.len(), 2);
    assert_eq!(wide_sp.series[0].name, "cpu");
    assert_eq!(
        (
            wide_sp.series[0].min,
            wide_sp.series[0].max,
            wide_sp.series[0].last
        ),
        (10.0, 90.0, 40.0)
    );
    assert_eq!(
        (
            wide_sp.series[1].min,
            wide_sp.series[1].max,
            wide_sp.series[1].last
        ),
        (7.0, 7.0, 7.0)
    );

    let wide_text_off = render_chart(
        wide_defs,
        wide_rows.clone(),
        &t_opts,
        TerminalContext::default(),
    );
    assert!(wide_text_off.contains("Metrics"));
    assert!(wide_text_off.contains("cpu"));
    assert!(wide_text_off.contains("flat"));
    assert!(wide_text_off.contains("min"));
    assert!(wide_text_off.contains("max"));
    assert!(wide_text_off.contains("last"));
    assert!(wide_text_off.contains("▄▄▄▄▄"));
    assert!(!wide_text_off.contains("\x1b["));

    t_opts.chart_color = ChartColor::On;
    let wide_text_on = render_chart(
        wide_defs,
        wide_rows.clone(),
        &t_opts,
        TerminalContext::default(),
    );
    assert!(wide_text_on.contains("\x1b[38;2;"));
    assert!(wide_text_on.contains("\x1b[0m"));

    let mut s_opts = svg_opts();
    s_opts.chart_kind = ChartKind::Sparkline;
    s_opts.chart_heading = "Metrics".to_owned();
    let wide_svg = render_chart(wide_defs, wide_rows, &s_opts, TerminalContext::default());
    assert_svg_invariants(&wide_svg);
    assert!(wide_svg.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(wide_svg.contains("<polygon class=\"m0\" fill-opacity=\"0.18\""));
    assert!(wide_svg.contains("<circle class=\"m0\""));
    assert!(wide_svg.contains("min 10 / max 90 / last 40"));
    assert!(wide_svg.contains("min 7 / max 7 / last 7"));

    // Long form: (x, series, y) sorts by x within each series.
    let long_defs = &[("t", "Int64"), ("host", "String"), ("load", "Float64")];
    let long_rows = vec![
        vec![Value::Int64(3), Value::string("web1"), Value::Float64(30.0)],
        vec![Value::Int64(1), Value::string("web1"), Value::Float64(10.0)],
        vec![Value::Int64(2), Value::string("web1"), Value::Float64(50.0)],
        vec![Value::Int64(2), Value::string("web2"), Value::Float64(8.0)],
        vec![Value::Int64(1), Value::string("web2"), Value::Float64(4.0)],
    ];

    let mut long_t = text_opts(ChartColor::Off);
    long_t.chart_kind = ChartKind::Sparkline;
    let long_model = collect_model(long_defs, long_rows.clone(), &long_t).unwrap();
    let ChartContent::Sparkline(ref long_sp) = long_model.content else {
        panic!("expected sparkline");
    };
    assert_eq!(long_sp.series[0].name, "web1");
    assert_eq!(long_sp.series[0].values, vec![10.0, 50.0, 30.0]);
    assert_eq!(long_sp.series[0].last, 30.0);
    assert_eq!(long_sp.series[1].name, "web2");
    assert_eq!(long_sp.series[1].values, vec![4.0, 8.0]);

    let long_text = render_chart(
        long_defs,
        long_rows.clone(),
        &long_t,
        TerminalContext::default(),
    );
    assert!(long_text.contains("web1"));
    assert!(long_text.contains("web2"));

    let mut long_s = svg_opts();
    long_s.chart_kind = ChartKind::Sparkline;
    let long_svg = render_chart(long_defs, long_rows, &long_s, TerminalContext::default());
    assert_svg_invariants(&long_svg);
    assert!(long_svg.contains("min 10 / max 50 / last 30"));
    assert!(long_svg.contains("min 4 / max 8 / last 8"));
}

/* -------------------------------------------------------------------------- */
/* Error cases for new chart kinds                                            */
/* -------------------------------------------------------------------------- */

#[test]
fn new_chart_kinds_validation_and_negative_value_errors() {
    // Negative Y values in stacked_bar (category and numeric) and stacked_area.
    for kind in [ChartKind::StackedBar, ChartKind::StackedArea] {
        let opts = FormatOptions {
            chart_kind: kind,
            ..FormatOptions::default()
        };
        let err = render_chart_err(
            &[("x", "Int64"), ("a", "Float64"), ("b", "Float64")],
            vec![vec![
                Value::Int64(1),
                Value::Float64(-0.5),
                Value::Float64(2.0),
            ]],
            &opts,
        );
        assert_eq!(
            err.error_code(),
            ErrorCode::InvalidArgument,
            "negative value in {kind:?}"
        );
    }

    let neg_cat_stacked = render_chart_err(
        &[("cat", "String"), ("a", "Float64"), ("b", "Float64")],
        vec![vec![
            Value::string("east"),
            Value::Float64(10.0),
            Value::Float64(-1.0),
        ]],
        &FormatOptions {
            chart_kind: ChartKind::StackedBar,
            ..FormatOptions::default()
        },
    );
    assert_eq!(neg_cat_stacked.error_code(), ErrorCode::InvalidArgument);

    // Negative size in bubble.
    let neg_bubble = render_chart_err(
        &[("x", "Float64"), ("y", "Float64"), ("sz", "Float64")],
        vec![vec![
            Value::Float64(1.0),
            Value::Float64(2.0),
            Value::Float64(-3.0),
        ]],
        &FormatOptions {
            chart_kind: ChartKind::Bubble,
            ..FormatOptions::default()
        },
    );
    assert_eq!(neg_bubble.error_code(), ErrorCode::InvalidArgument);

    // Negative value in pie and donut.
    for kind in [ChartKind::Pie, ChartKind::Donut] {
        let err = render_chart_err(
            &[("label", "String"), ("val", "Float64")],
            vec![vec![Value::string("a"), Value::Float64(-2.0)]],
            &FormatOptions {
                chart_kind: kind,
                ..FormatOptions::default()
            },
        );
        assert_eq!(
            err.error_code(),
            ErrorCode::InvalidArgument,
            "negative value in {kind:?}"
        );
    }

    // Invalid candlestick column counts.
    let candle_opts = FormatOptions {
        chart_kind: ChartKind::Candlestick,
        ..FormatOptions::default()
    };

    // Too few columns (3 numeric columns).
    let too_few = render_chart_err(
        &[("o", "Float64"), ("h", "Float64"), ("l", "Float64")],
        vec![vec![
            Value::Float64(1.0),
            Value::Float64(2.0),
            Value::Float64(0.5),
        ]],
        &candle_opts,
    );
    assert_eq!(too_few.error_code(), ErrorCode::InvalidArgument);

    // Too many columns without explicit chart_y_columns (6 numeric columns).
    let too_many = render_chart_err(
        &[
            ("t", "Int64"),
            ("o", "Float64"),
            ("h", "Float64"),
            ("l", "Float64"),
            ("c", "Float64"),
            ("vol", "Float64"),
        ],
        vec![vec![
            Value::Int64(1),
            Value::Float64(1.0),
            Value::Float64(2.0),
            Value::Float64(0.5),
            Value::Float64(1.5),
            Value::Float64(100.0),
        ]],
        &candle_opts,
    );
    assert_eq!(too_many.error_code(), ErrorCode::InvalidArgument);

    // Explicit chart_y_columns with != 4 columns.
    let bad_explicit_y = render_chart_err(
        &[
            ("t", "Int64"),
            ("o", "Float64"),
            ("h", "Float64"),
            ("l", "Float64"),
            ("c", "Float64"),
        ],
        vec![vec![
            Value::Int64(1),
            Value::Float64(1.0),
            Value::Float64(2.0),
            Value::Float64(0.5),
            Value::Float64(1.5),
        ]],
        &FormatOptions {
            chart_kind: ChartKind::Candlestick,
            chart_y_columns: "o,h,l".to_owned(),
            ..FormatOptions::default()
        },
    );
    assert_eq!(bad_explicit_y.error_code(), ErrorCode::InvalidArgument);

    // Explicit chart_x_column with only 3 remaining numeric columns.
    let bad_explicit_x = render_chart_err(
        &[
            ("t", "Int64"),
            ("o", "Float64"),
            ("h", "Float64"),
            ("l", "Float64"),
        ],
        vec![vec![
            Value::Int64(1),
            Value::Float64(1.0),
            Value::Float64(2.0),
            Value::Float64(0.5),
        ]],
        &FormatOptions {
            chart_kind: ChartKind::Candlestick,
            chart_x_column: "t".to_owned(),
            ..FormatOptions::default()
        },
    );
    assert_eq!(bad_explicit_x.error_code(), ErrorCode::InvalidArgument);
}
