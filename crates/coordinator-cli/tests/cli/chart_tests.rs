/*!
 * End-to-end tests for CLI and HTTP chart rendering across SVG, text, and heatmap output formats.
 */

use super::harness::*;

#[test]
fn chart_piped_cli_renders_svg_by_default_and_supports_text_and_heatmap_settings() {
    let server = Server::new();
    let base_query = "SELECT number AS x, number * 10 AS y FROM numbers(5)";

    // Piped stdout with default chart_render = 'auto' emits standalone SVG.
    for output in [
        server.client(&format!("{base_query} FORMAT chart\n")),
        server.client(&format!("{base_query} FORMAT cHaRt\n")),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                base_query,
                "--format",
                "chart",
                "--tcp",
                &native(&server.address),
            ],
            "",
        ),
        run(
            BINARY.as_ref(),
            &[
                "--query",
                base_query,
                "--output-format",
                "chart",
                "--tcp",
                &native(&server.address),
            ],
            "",
        ),
    ] {
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        let svg = String::from_utf8(output.stdout).expect("chart SVG is valid UTF-8");
        assert!(
            svg.starts_with("<svg xmlns=\"http://www.w3.org/2000/svg\""),
            "{svg}"
        );
        assert!(svg.trim_end().ends_with("</svg>"), "{svg}");
    }

    // Explicit text mode with color off, fixed dimensions, and heading.
    let text_out = server.client(
        "SELECT number AS x, number * 10 AS y FROM numbers(5) \
         SETTINGS chart_render = 'text', chart_color = 'off', \
         chart_text_cols = 60, chart_text_rows = 12, chart_heading = 'Demo' FORMAT chart\n",
    );
    assert!(text_out.status.success(), "{text_out:?}");
    assert!(text_out.stderr.is_empty(), "{text_out:?}");
    let text = String::from_utf8(text_out.stdout).expect("chart text is valid UTF-8");
    assert!(!text.starts_with("<svg"), "{text}");
    assert!(!text.is_empty(), "expected non-empty text chart");
    assert!(text.contains("Demo"), "missing heading in:\n{text}");
    assert!(!text.contains("\x1b["), "unexpected ANSI escape:\n{text}");

    // End-to-end heatmap with explicit X, Y, value columns, bins, SVG dimensions, and row limit.
    let heatmap_out = server.client(
        "SELECT number AS x, number % 5 AS y, number + 1 AS v FROM numbers(25) \
         SETTINGS chart_kind = 'heatmap', chart_x_column = 'x', chart_y_columns = 'y', \
         chart_value_columns = 'v', chart_bins = 20, chart_svg_width = 600, \
         chart_svg_height = 300, max_chart_rows = 100 FORMAT chart\n",
    );
    assert!(heatmap_out.status.success(), "{heatmap_out:?}");
    assert!(heatmap_out.stderr.is_empty(), "{heatmap_out:?}");
    let heatmap_svg = String::from_utf8(heatmap_out.stdout).expect("heatmap SVG is valid UTF-8");
    assert!(heatmap_svg.starts_with("<svg "), "{heatmap_svg}");
    assert!(
        heatmap_svg.contains("width=\"600\"") && heatmap_svg.contains("height=\"300\""),
        "{heatmap_svg}"
    );
    assert!(heatmap_svg.trim_end().ends_with("</svg>"), "{heatmap_svg}");
}

#[test]
fn chart_http_sets_svg_and_text_content_types() {
    let server = Server::new();

    // Default chart_render = 'auto' returns image/svg+xml and an SVG body.
    let svg_resp = http_with_body(
        &server.http_address,
        "POST",
        "/",
        None,
        b"SELECT number AS x, number * 10 AS y FROM numbers(5) FORMAT chart",
    );
    assert_eq!(svg_resp.status, 200);
    assert_eq!(
        svg_resp.headers.get("content-type").map(String::as_str),
        Some("image/svg+xml; charset=UTF-8")
    );
    let svg_body = svg_resp.text();
    assert!(svg_body.starts_with("<svg "), "{svg_body}");
    assert!(svg_body.trim_end().ends_with("</svg>"), "{svg_body}");

    // SQL SETTINGS chart_render = 'text' switches Content-Type to text/plain and returns text.
    let text_sql_resp = http_with_body(
        &server.http_address,
        "POST",
        "/",
        None,
        b"SELECT number AS x, number * 10 AS y FROM numbers(5) SETTINGS chart_render = 'text', chart_color = 'off', chart_heading = 'HTTP Text' FORMAT chart",
    );
    assert_eq!(text_sql_resp.status, 200);
    assert_eq!(
        text_sql_resp
            .headers
            .get("content-type")
            .map(String::as_str),
        Some("text/plain; charset=UTF-8")
    );
    let text_sql_body = text_sql_resp.text();
    assert!(!text_sql_body.starts_with("<svg"), "{text_sql_body}");
    assert!(!text_sql_body.is_empty(), "{text_sql_body}");
    assert!(text_sql_body.contains("HTTP Text"), "{text_sql_body}");
    assert!(!text_sql_body.contains("\x1b["), "{text_sql_body}");

    // URL query parameter ?chart_render=text also selects text/plain and renders text.
    let text_param_resp = http_with_body(
        &server.http_address,
        "POST",
        "/?chart_render=text&chart_color=off",
        None,
        b"SELECT number AS x, number * 10 AS y FROM numbers(5) FORMAT chart",
    );
    assert_eq!(text_param_resp.status, 200);
    assert_eq!(
        text_param_resp
            .headers
            .get("content-type")
            .map(String::as_str),
        Some("text/plain; charset=UTF-8")
    );
    let text_param_body = text_param_resp.text();
    assert!(!text_param_body.starts_with("<svg"), "{text_param_body}");
    assert!(!text_param_body.is_empty(), "{text_param_body}");
    assert!(!text_param_body.contains("\x1b["), "{text_param_body}");
}

#[test]
fn chart_cli_flags_configure_rendering_and_enforce_row_limit() {
    let server = Server::new();
    let addr = native(&server.address);

    // CLI flags for text chart rendering.
    let text_out = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT number AS x, number * 2 AS y FROM numbers(5)",
            "--format",
            "chart",
            "--chart_kind",
            "line",
            "--chart_render",
            "text",
            "--chart_color",
            "off",
            "--chart_text_cols",
            "60",
            "--chart_text_rows",
            "12",
            "--chart_heading",
            "FlagChart",
            "--chart_x_column",
            "x",
            "--chart_y_columns",
            "y",
            "--max_chart_rows",
            "100",
            "--tcp",
            &addr,
        ],
        "",
    );
    assert!(text_out.status.success(), "{text_out:?}");
    assert!(text_out.stderr.is_empty(), "{text_out:?}");
    let text = String::from_utf8(text_out.stdout).expect("chart text is valid UTF-8");
    assert!(!text.starts_with("<svg"), "{text}");
    assert!(!text.is_empty(), "{text}");
    assert!(text.contains("FlagChart"), "{text}");
    assert!(!text.contains("\x1b["), "{text}");

    // CLI flags for heatmap SVG rendering.
    let heatmap_out = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT number AS x, number % 4 AS y, number + 1 AS v FROM numbers(12)",
            "--format",
            "chart",
            "--chart_kind",
            "heatmap",
            "--chart_render",
            "svg",
            "--chart_x_column",
            "x",
            "--chart_y_columns",
            "y",
            "--chart_value_columns",
            "v",
            "--chart_bins",
            "10",
            "--chart_svg_width",
            "500",
            "--chart_svg_height",
            "250",
            "--max_chart_rows",
            "100",
            "--tcp",
            &addr,
        ],
        "",
    );
    assert!(heatmap_out.status.success(), "{heatmap_out:?}");
    assert!(heatmap_out.stderr.is_empty(), "{heatmap_out:?}");
    let svg = String::from_utf8(heatmap_out.stdout).expect("heatmap SVG is valid UTF-8");
    assert!(svg.starts_with("<svg "), "{svg}");
    assert!(
        svg.contains("width=\"500\"") && svg.contains("height=\"250\""),
        "{svg}"
    );

    // Exceeding --max_chart_rows reports SQL_LIMIT_EXCEEDED and exits non-zero.
    let limited = run(
        BINARY.as_ref(),
        &[
            "--query",
            "SELECT number AS x, number AS y FROM numbers(10)",
            "--format",
            "chart",
            "--max_chart_rows",
            "2",
            "--tcp",
            &addr,
        ],
        "",
    );
    assert!(!limited.status.success(), "{limited:?}");
    let stderr = String::from_utf8_lossy(&limited.stderr);
    assert!(stderr.contains("SQL_LIMIT_EXCEEDED"), "{stderr}");
}

#[test]
fn chart_cli_supports_all_new_chart_kinds_in_svg_and_text() {
    let server = Server::new();
    let addr = native(&server.address);

    type FlagPair<'a> = (&'a str, &'a str);
    type ChartKindCase<'a> = (
        &'a str,
        &'a str,
        &'a str,
        &'a str,
        &'a [FlagPair<'a>],
        &'a str,
        &'a str,
    );
    let cases: &[ChartKindCase<'_>] = &[
        (
            "area",
            "SELECT number AS x, number * 10 AS y FROM numbers(6)",
            "AreaDemo",
            "<polygon class=\"m0\"",
            &[],
            "AreaDemo",
            "\u{28FF}",
        ),
        (
            "stacked_bar",
            "SELECT * FROM (SELECT 'North' AS region, 60 AS web, 40 AS app UNION ALL SELECT 'South' AS region, 20 AS web, 30 AS app)",
            "StackedBarDemo",
            "<rect class=\"m1\"",
            &[],
            "North",
            "South",
        ),
        (
            "stacked_area",
            "SELECT number + 1 AS day, (number + 1) * 10 AS free, (number + 1) * 5 AS pro FROM numbers(4)",
            "StackedAreaDemo",
            "<polygon class=\"m1\"",
            &[],
            "free",
            "pro",
        ),
        (
            "step",
            "SELECT number AS t, (number % 3 + 1) * 10 AS rate FROM numbers(5)",
            "StepDemo",
            "<polyline class=\"m0\"",
            &[],
            "StepDemo",
            "─",
        ),
        (
            "histogram",
            "SELECT number + 1 AS ms FROM numbers(25)",
            "HistogramDemo",
            "<rect class=\"m0\"",
            &[("--chart_bins", "5")],
            "HistogramDemo",
            "count",
        ),
        (
            "boxplot",
            "SELECT CASE WHEN number < 5 THEN 'auth' ELSE 'api' END AS service, (number + 1) * 10 AS ms FROM numbers(10)",
            "BoxplotDemo",
            "box-median",
            &[],
            "auth",
            "api",
        ),
        (
            "candlestick",
            "SELECT * FROM (SELECT 1 AS day, 100 AS open, 130 AS high, 90 AS low, 120 AS close UNION ALL SELECT 2 AS day, 120 AS open, 125 AS high, 85 AS low, 95 AS close UNION ALL SELECT 3 AS day, 105 AS open, 115 AS high, 95 AS low, 105 AS close)",
            "CandleDemo",
            "candle-bull",
            &[],
            "CandleDemo",
            "│",
        ),
        (
            "bubble",
            "SELECT * FROM (SELECT 1 AS growth, 10 AS margin, 20 AS rev, 'core' AS segment UNION ALL SELECT 5 AS growth, 50 AS margin, 50 AS rev, 'core' AS segment UNION ALL SELECT 10 AS growth, 90 AS margin, 100 AS rev, 'edge' AS segment)",
            "BubbleDemo",
            "<circle class=\"m0\"",
            &[("--chart_value_columns", "rev")],
            "core",
            "edge",
        ),
        (
            "pie",
            "SELECT * FROM (SELECT 'Linux' AS os, 60 AS users UNION ALL SELECT 'macOS' AS os, 40 AS users)",
            "PieDemo",
            "<path class=\"m0\"",
            &[],
            "Linux",
            "60.0%",
        ),
        (
            "donut",
            "SELECT * FROM (SELECT 'Linux' AS os, 60 AS users UNION ALL SELECT 'macOS' AS os, 40 AS users)",
            "DonutDemo",
            "donut-total",
            &[],
            "Total: 100",
            "macOS",
        ),
        (
            "sparkline",
            "SELECT (number + 1) * 10 AS cpu, 7 AS flat FROM numbers(5)",
            "SparklineDemo",
            "<polyline class=\"m0\"",
            &[],
            "cpu",
            "last",
        ),
    ];

    for &(kind, query, heading, svg_marker, extra_flags, text_marker_a, text_marker_b) in cases {
        let mut svg_args = vec![
            "--query",
            query,
            "--format",
            "chart",
            "--chart_kind",
            kind,
            "--chart_render",
            "svg",
            "--chart_heading",
            heading,
            "--tcp",
            &addr,
        ];
        for &(flag, val) in extra_flags {
            svg_args.push(flag);
            svg_args.push(val);
        }
        let svg_out = run(BINARY.as_ref(), &svg_args, "");
        assert!(svg_out.status.success(), "{kind} svg failed: {svg_out:?}");
        assert!(svg_out.stderr.is_empty(), "{kind} svg stderr: {svg_out:?}");
        let svg = String::from_utf8(svg_out.stdout).expect("chart SVG is valid UTF-8");
        assert!(svg.starts_with("<svg "), "{kind} svg:\n{svg}");
        assert!(svg.trim_end().ends_with("</svg>"), "{kind} svg:\n{svg}");
        assert!(svg.contains(heading), "{kind} svg missing heading:\n{svg}");
        assert!(
            svg.contains(svg_marker),
            "{kind} svg missing marker `{svg_marker}`:\n{svg}"
        );

        let mut text_args = vec![
            "--query",
            query,
            "--format",
            "chart",
            "--chart_kind",
            kind,
            "--chart_render",
            "text",
            "--chart_color",
            "off",
            "--chart_text_cols",
            "80",
            "--chart_text_rows",
            "16",
            "--chart_heading",
            heading,
            "--tcp",
            &addr,
        ];
        for &(flag, val) in extra_flags {
            text_args.push(flag);
            text_args.push(val);
        }
        let text_out = run(BINARY.as_ref(), &text_args, "");
        assert!(
            text_out.status.success(),
            "{kind} text failed: {text_out:?}"
        );
        assert!(
            text_out.stderr.is_empty(),
            "{kind} text stderr: {text_out:?}"
        );
        let text = String::from_utf8(text_out.stdout).expect("chart text is valid UTF-8");
        assert!(!text.starts_with("<svg"), "{kind} text:\n{text}");
        assert!(!text.contains("\x1b["), "{kind} text ANSI:\n{text}");
        assert!(
            text.contains(text_marker_a) && text.contains(text_marker_b),
            "{kind} text missing `{text_marker_a}` / `{text_marker_b}`:\n{text}"
        );
    }
}
