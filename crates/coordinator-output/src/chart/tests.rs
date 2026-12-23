/*! Comprehensive unit tests for the `chart` output format and renderers. */

use coordinator_fileformat::input::InputColumn;
use coordinator_fileformat::options::{
    ChartCharset, ChartColor, ChartKind, ChartRender, FormatOptions,
};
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

fn text_opts(charset: ChartCharset, color: ChartColor) -> FormatOptions {
    FormatOptions {
        chart_render: ChartRender::Text,
        chart_charset: charset,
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
/* All 4 chart kinds in Unicode text, ASCII text, ANSI color on/off, and SVG  */
/* -------------------------------------------------------------------------- */

#[test]
fn all_four_chart_kinds_render_in_unicode_ascii_color_and_svg() {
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
        let mut uni_off = text_opts(ChartCharset::Unicode, ChartColor::Off);
        uni_off.chart_kind = kind;
        let out_uni_off = render_chart(&defs, rows.clone(), &uni_off, TerminalContext::default());
        assert!(!out_uni_off.is_empty(), "{label} unicode off");
        assert!(
            !out_uni_off.contains("\x1b["),
            "{label} color off must not emit ANSI escapes"
        );

        // Unicode text, color on
        let mut uni_on = text_opts(ChartCharset::Unicode, ChartColor::On);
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

        // ASCII text, color off
        let mut ascii_off = text_opts(ChartCharset::Ascii, ChartColor::Off);
        ascii_off.chart_kind = kind;
        let out_ascii = render_chart(&defs, rows.clone(), &ascii_off, TerminalContext::default());
        assert!(!out_ascii.is_empty(), "{label} ascii");
        assert!(
            out_ascii.is_ascii(),
            "{label} ascii output must be pure ASCII"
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
        let mut opts = text_opts(ChartCharset::Unicode, ChartColor::Off);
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
/* Heatmap variants, negative value error, and chart_heatmap_bins             */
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
fn heatmap_rejects_negative_values_and_honors_chart_heatmap_bins() {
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

    // chart_heatmap_bins bounds tile counts in rendered SVG and text.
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
        chart_heatmap_bins: 4,
        ..FormatOptions::default()
    };
    let fine = FormatOptions {
        chart_kind: ChartKind::Heatmap,
        chart_render: ChartRender::Svg,
        chart_heatmap_bins: 20,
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
        "finer chart_heatmap_bins should emit more tiles ({fine_tiles} vs {coarse_tiles})"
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
            &text_opts(ChartCharset::Unicode, ChartColor::Off),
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

    let mut narrow_opts = text_opts(ChartCharset::Unicode, ChartColor::Off);
    narrow_opts.chart_text_cols = 30;
    narrow_opts.chart_text_rows = 10;
    let narrow = render_chart(defs, rows.clone(), &narrow_opts, TerminalContext::default());

    let mut wide_opts = text_opts(ChartCharset::Unicode, ChartColor::Off);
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
