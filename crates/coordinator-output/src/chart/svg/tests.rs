use coordinator_fileformat::options::FormatOptions;

use super::render_svg;
use crate::chart::model::{
    BoxplotChart, BubbleChart, CandlestickChart, ChartContent, ChartModel, HeatmapChart,
    HeatmapSample, HeatmapYAxis, HeatmapYVal, HistogramChart, PieChart, SeriesData, SparklineChart,
    StandardChart, StandardKind, XAxisKind,
};

fn render_to_string(model: Option<&ChartModel>, options: &FormatOptions) -> String {
    let mut out = Vec::new();
    render_svg(model, options, &mut out).unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn none_model_produces_minimal_valid_svg() {
    let svg = render_to_string(None, &FormatOptions::default());
    assert!(svg.starts_with("<svg xmlns=\"http://www.w3.org/2000/svg\""));
    assert!(svg.contains("viewBox=\"0 0 800 400\""));
    assert!(svg.contains("prefers-color-scheme: dark"));
    assert!(svg.contains("No data"));
    assert!(!svg.contains("<script"));
    assert!(svg.trim_end().ends_with("</svg>"));
}

#[test]
fn line_chart_emits_series_classes_tooltips_and_escapes_xml() {
    let model = ChartModel {
        heading: "Sales <Q1 & Q2>".to_owned(),
        show_legend: true,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::Line,
            x_kind: XAxisKind::Numeric,
            x_label: "day".to_owned(),
            y_label: "rev".to_owned(),
            categories: Vec::new(),
            series: vec![
                SeriesData {
                    name: "A&B".to_owned(),
                    points: vec![(1.0, 10.0), (2.0, 20.0), (3.0, 15.0)],
                },
                SeriesData {
                    name: "<script>alert(1)</script>".to_owned(),
                    points: vec![(1.0, 5.0), (2.0, 12.0), (3.0, 18.0)],
                },
            ],
        }),
    };

    let svg = render_to_string(Some(&model), &FormatOptions::default());
    assert!(!svg.contains("<script>"));
    assert!(svg.contains("Sales &lt;Q1 &amp; Q2&gt;"));
    assert!(svg.contains("A&amp;B"));
    assert!(svg.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    assert!(svg.contains("<polyline class=\"m0\""));
    assert!(svg.contains("<polyline class=\"m1\""));
    assert!(svg.contains("<rect class=\"k0\""));
    assert!(svg.contains("<text class=\"k0\""));
    assert!(svg.contains("<rect class=\"k1\""));
    assert!(svg.contains("<text class=\"k1\""));
    assert!(svg.contains("<title>A&amp;B (2): 20</title>"));
}

#[test]
fn horizontal_bar_chart_auto_expands_height_and_handles_negatives() {
    let categories: Vec<String> = (0..40).map(|i| format!("cat_{i}")).collect();
    let points: Vec<(f64, f64)> = (0..40)
        .map(|i| {
            (
                i as f64,
                if i % 2 == 0 {
                    (i + 1) as f64
                } else {
                    -((i + 1) as f64)
                },
            )
        })
        .collect();
    let model = ChartModel {
        heading: String::new(),
        show_legend: false,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::Bar,
            x_kind: XAxisKind::Category,
            x_label: "cat".to_owned(),
            y_label: "val".to_owned(),
            categories,
            series: vec![SeriesData {
                name: "val".to_owned(),
                points,
            }],
        }),
    };

    let svg = render_to_string(Some(&model), &FormatOptions::default());
    assert!(svg.contains("<rect class=\"m0\""));
    assert!(svg.contains("<g class=\"bar-vals\">"));
    assert!(svg.contains("<text class=\"m0\""));
    assert!(svg.contains("<title>cat_0: 1</title>"));
    assert!(svg.contains("<title>cat_1: -2</title>"));
    // 40 categories * 30px exceeds default 400px height.
    assert!(!svg.contains("height=\"400\""));
}

#[test]
fn vertical_bar_chart_auto_expands_width_for_dense_multi_series() {
    let series: Vec<SeriesData> = (0..10)
        .map(|s| SeriesData {
            name: format!("s{s}"),
            points: (0..200).map(|x| (x as f64, (s + 1) as f64)).collect(),
        })
        .collect();
    let model = ChartModel {
        heading: String::new(),
        show_legend: true,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::Bar,
            x_kind: XAxisKind::Numeric,
            x_label: "x".to_owned(),
            y_label: "y".to_owned(),
            categories: Vec::new(),
            series,
        }),
    };

    let svg = render_to_string(Some(&model), &FormatOptions::default());
    assert!(svg.contains("<rect class=\"m0\""));
    assert!(svg.contains("<rect class=\"m9\""));
    // 200 * 10 bars * 0.5px / 0.8 = 1250px plot width > default 800px canvas width.
    assert!(!svg.contains("width=\"800\""));
}

#[test]
fn scatter_and_edge_cases_render_without_panicking() {
    let constant_single = ChartModel {
        heading: "Edge".to_owned(),
        show_legend: false,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::Scatter,
            x_kind: XAxisKind::Numeric,
            x_label: "x".to_owned(),
            y_label: "y".to_owned(),
            categories: Vec::new(),
            series: vec![SeriesData {
                name: "y".to_owned(),
                points: vec![(0.0, 0.0)],
            }],
        }),
    };
    let svg = render_to_string(Some(&constant_single), &FormatOptions::default());
    assert!(svg.contains("<circle class=\"m0\""));
    assert!(svg.contains("<title>0: 0</title>"));
    assert!(!svg.contains("NaN"));
}

#[test]
fn single_and_multi_series_heatmaps_render_gradient_and_rgb_mixing() {
    let single = ChartModel {
        heading: "Density".to_owned(),
        show_legend: false,
        content: ChartContent::Heatmap(HeatmapChart {
            x_kind: XAxisKind::Numeric,
            x_label: "hour".to_owned(),
            y_axis: HeatmapYAxis::Category {
                label: "region".to_owned(),
                categories: vec!["us".to_owned(), "eu".to_owned()],
            },
            value_label: "count".to_owned(),
            series_names: vec!["count".to_owned()],
            samples: vec![
                HeatmapSample {
                    x: 0.0,
                    y: HeatmapYVal::Category(0),
                    series_idx: 0,
                    weight: 5.0,
                },
                HeatmapSample {
                    x: 1.0,
                    y: HeatmapYVal::Category(1),
                    series_idx: 0,
                    weight: 10.0,
                },
            ],
        }),
    };
    let opts = FormatOptions {
        chart_bins: 10,
        ..FormatOptions::default()
    };
    let svg_single = render_to_string(Some(&single), &opts);
    assert!(svg_single.contains("<linearGradient id=\"hm-grad\""));
    assert!(svg_single.contains(">0</text>"));
    assert!(svg_single.contains(">10</text>"));
    assert!(svg_single.contains("<title>0, us: count = 5</title>"));

    let multi = ChartModel {
        heading: "Mixed".to_owned(),
        show_legend: true,
        content: ChartContent::Heatmap(HeatmapChart {
            x_kind: XAxisKind::Numeric,
            x_label: "x".to_owned(),
            y_axis: HeatmapYAxis::SingleStripe,
            value_label: String::new(),
            series_names: vec!["alpha".to_owned(), "beta".to_owned()],
            samples: vec![
                HeatmapSample {
                    x: 1.0,
                    y: HeatmapYVal::None,
                    series_idx: 0,
                    weight: 4.0,
                },
                HeatmapSample {
                    x: 1.0,
                    y: HeatmapYVal::None,
                    series_idx: 1,
                    weight: 4.0,
                },
            ],
        }),
    };
    let svg_multi = render_to_string(Some(&multi), &opts);
    assert!(!svg_multi.contains("<linearGradient"));
    assert!(svg_multi.contains("<rect class=\"k0\""));
    assert!(svg_multi.contains("<text class=\"k1\""));
    assert!(svg_multi.contains("alpha: 4, beta: 4 (total: 8)"));
}

#[test]
fn area_step_and_stacked_area_render_valid_svg() {
    let area = ChartModel {
        heading: "Area".to_owned(),
        show_legend: true,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::Area,
            x_kind: XAxisKind::Numeric,
            x_label: "x".to_owned(),
            y_label: "y".to_owned(),
            categories: Vec::new(),
            series: vec![SeriesData {
                name: "s0".to_owned(),
                points: vec![(1.0, 10.0), (2.0, 25.0), (3.0, 15.0)],
            }],
        }),
    };
    let svg_area = render_to_string(Some(&area), &FormatOptions::default());
    assert!(svg_area.contains("<polygon class=\"m0\" fill-opacity=\"0.24\""));
    assert!(svg_area.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(svg_area.contains("<circle class=\"m0\""));
    assert!(!svg_area.contains("<script"));
    assert!(!svg_area.contains("NaN"));

    let step = ChartModel {
        heading: "Step".to_owned(),
        show_legend: false,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::Step,
            x_kind: XAxisKind::Numeric,
            x_label: "t".to_owned(),
            y_label: "v".to_owned(),
            categories: Vec::new(),
            series: vec![SeriesData {
                name: "v".to_owned(),
                points: vec![(1.0, 5.0), (2.0, 15.0), (3.0, 10.0)],
            }],
        }),
    };
    let svg_step = render_to_string(Some(&step), &FormatOptions::default());
    assert!(svg_step.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(svg_step.contains("<title>2: 15</title>"));

    let stacked_area = ChartModel {
        heading: "Stacked Area".to_owned(),
        show_legend: true,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::StackedArea,
            x_kind: XAxisKind::Numeric,
            x_label: "day".to_owned(),
            y_label: "total".to_owned(),
            categories: Vec::new(),
            series: vec![
                SeriesData {
                    name: "a".to_owned(),
                    points: vec![(1.0, 4.0), (3.0, 8.0)],
                },
                SeriesData {
                    name: "b".to_owned(),
                    points: vec![(1.0, 2.0), (2.0, 5.0), (3.0, 3.0)],
                },
            ],
        }),
    };
    let svg_sa = render_to_string(Some(&stacked_area), &FormatOptions::default());
    assert!(svg_sa.contains("<polygon class=\"m0\" fill-opacity=\"0.72\""));
    assert!(svg_sa.contains("<polygon class=\"m1\" fill-opacity=\"0.72\""));
    assert!(svg_sa.contains("<polyline class=\"m1\" fill=\"none\""));
    assert!(svg_sa.contains("(total: 11)"));
}

#[test]
fn stacked_bars_render_horizontal_and_vertical_segments() {
    let horiz = ChartModel {
        heading: "Stacked H".to_owned(),
        show_legend: true,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::StackedBar,
            x_kind: XAxisKind::Category,
            x_label: "region".to_owned(),
            y_label: "sales".to_owned(),
            categories: vec!["us".to_owned(), "eu".to_owned()],
            series: vec![
                SeriesData {
                    name: "web".to_owned(),
                    points: vec![(0.0, 10.0), (1.0, 5.0)],
                },
                SeriesData {
                    name: "app".to_owned(),
                    points: vec![(0.0, 15.0), (1.0, 20.0)],
                },
            ],
        }),
    };
    let svg_h = render_to_string(Some(&horiz), &FormatOptions::default());
    assert!(svg_h.contains("<rect class=\"m0\""));
    assert!(svg_h.contains("<rect class=\"m1\""));
    assert!(svg_h.contains("<title>us, web: 10 (total: 25)</title>"));
    assert!(svg_h.contains("<title>eu, app: 20 (total: 25)</title>"));

    let vert = ChartModel {
        heading: "Stacked V".to_owned(),
        show_legend: true,
        content: ChartContent::Standard(StandardChart {
            kind: StandardKind::StackedBar,
            x_kind: XAxisKind::Numeric,
            x_label: "year".to_owned(),
            y_label: "rev".to_owned(),
            categories: Vec::new(),
            series: vec![
                SeriesData {
                    name: "p1".to_owned(),
                    points: vec![(2024.0, 30.0), (2025.0, 40.0)],
                },
                SeriesData {
                    name: "p2".to_owned(),
                    points: vec![(2024.0, 20.0), (2025.0, 10.0)],
                },
            ],
        }),
    };
    let svg_v = render_to_string(Some(&vert), &FormatOptions::default());
    assert!(svg_v.contains("<title>2024, p1: 30 (total: 50)</title>"));
    assert!(svg_v.contains("<title>2025, p2: 10 (total: 50)</title>"));
}

#[test]
fn histogram_boxplot_candlestick_and_bubble_render_valid_svg() {
    use crate::chart::model::{BoxSummary, BubblePoint, BubbleSeries, Candle, HistogramBin};

    let hist = ChartModel {
        heading: "Latency".to_owned(),
        show_legend: false,
        content: ChartContent::Histogram(HistogramChart {
            x_label: "ms".to_owned(),
            series_names: vec!["ms".to_owned()],
            bins: vec![
                HistogramBin {
                    start: 0.0,
                    end: 10.0,
                    counts: vec![5],
                },
                HistogramBin {
                    start: 10.0,
                    end: 20.0,
                    counts: vec![12],
                },
            ],
        }),
    };
    let svg_hist = render_to_string(Some(&hist), &FormatOptions::default());
    assert!(svg_hist.contains("<rect class=\"m0\""));
    assert!(svg_hist.contains("<title>[0, 10): 5</title>"));
    assert!(svg_hist.contains("<title>[10, 20): 12</title>"));

    let boxes: Vec<BoxSummary> = (0..15)
        .map(|i| BoxSummary {
            name: format!("g{i}"),
            min: 1.0,
            q1: 3.0,
            median: 5.0,
            q3: 8.0,
            max: 12.0,
            count: 20,
        })
        .collect();
    let boxplot = ChartModel {
        heading: "Dist".to_owned(),
        show_legend: false,
        content: ChartContent::Boxplot(BoxplotChart {
            group_label: "group".to_owned(),
            value_label: "val".to_owned(),
            boxes,
        }),
    };
    let svg_box = render_to_string(Some(&boxplot), &FormatOptions::default());
    assert!(svg_box.contains("fill-opacity=\"0.35\""));
    assert!(svg_box.contains("box-median"));
    assert!(svg_box.contains("g0: min=1, Q1=3, median=5, Q3=8, max=12 (n=20)"));
    assert!(!svg_box.contains("height=\"400\""));

    let candles = ChartModel {
        heading: "OHLC".to_owned(),
        show_legend: false,
        content: ChartContent::Candlestick(CandlestickChart {
            x_kind: XAxisKind::Numeric,
            x_label: "day".to_owned(),
            y_label: "price".to_owned(),
            categories: Vec::new(),
            candles: vec![
                Candle {
                    x: 1.0,
                    open: 100.0,
                    high: 115.0,
                    low: 95.0,
                    close: 110.0,
                },
                Candle {
                    x: 2.0,
                    open: 110.0,
                    high: 112.0,
                    low: 100.0,
                    close: 102.0,
                },
                Candle {
                    x: 3.0,
                    open: 105.0,
                    high: 108.0,
                    low: 101.0,
                    close: 105.0,
                },
            ],
        }),
    };
    let svg_c = render_to_string(Some(&candles), &FormatOptions::default());
    assert!(svg_c.contains("--bull:#1a7f37"));
    assert!(svg_c.contains("--bear:#cf222e"));
    assert!(svg_c.contains("--bull:#3fb950"));
    assert!(svg_c.contains("--bear:#f85149"));
    assert!(svg_c.contains("candle-bull"));
    assert!(svg_c.contains("candle-bear"));
    assert!(svg_c.contains("<title>1 | O: 100 H: 115 L: 95 C: 110</title>"));

    let bubble = ChartModel {
        heading: "Bubbles".to_owned(),
        show_legend: true,
        content: ChartContent::Bubble(BubbleChart {
            x_kind: XAxisKind::Numeric,
            x_label: "x".to_owned(),
            y_label: "y".to_owned(),
            size_label: "pop".to_owned(),
            series: vec![BubbleSeries {
                name: "north".to_owned(),
                points: vec![
                    BubblePoint {
                        x: 1.0,
                        y: 2.0,
                        size: 100.0,
                    },
                    BubblePoint {
                        x: 3.0,
                        y: 4.0,
                        size: 0.0,
                    },
                ],
            }],
        }),
    };
    let svg_b = render_to_string(Some(&bubble), &FormatOptions::default());
    assert!(svg_b.contains("<circle class=\"m0\" fill-opacity=\"0.55\""));
    assert!(svg_b.contains("<title>north (1, 2) pop=100</title>"));
    assert!(svg_b.contains("r=\"24\""));
    assert!(svg_b.contains("r=\"3.5\""));
}

#[test]
fn pie_donut_and_sparkline_render_valid_svg() {
    use crate::chart::model::{PieSlice, SparklineSeries};

    let pie = ChartModel {
        heading: "Share".to_owned(),
        show_legend: true,
        content: ChartContent::Pie(PieChart {
            donut: false,
            label_name: "os".to_owned(),
            value_name: "users".to_owned(),
            total: 100.0,
            slices: vec![
                PieSlice {
                    name: "Linux".to_owned(),
                    value: 60.0,
                },
                PieSlice {
                    name: "macOS".to_owned(),
                    value: 40.0,
                },
            ],
        }),
    };
    let svg_pie = render_to_string(Some(&pie), &FormatOptions::default());
    assert!(svg_pie.contains("<path class=\"m0\" d=\"M "));
    assert!(svg_pie.contains("<title>Linux: 60 (60%)</title>"));
    assert!(svg_pie.contains("<rect class=\"k1\""));
    assert!(svg_pie.contains("macOS (40%)"));

    let single_donut = ChartModel {
        heading: String::new(),
        show_legend: true,
        content: ChartContent::Pie(PieChart {
            donut: true,
            label_name: "k".to_owned(),
            value_name: "rev".to_owned(),
            total: 250.0,
            slices: vec![PieSlice {
                name: "Only".to_owned(),
                value: 250.0,
            }],
        }),
    };
    let svg_donut = render_to_string(Some(&single_donut), &FormatOptions::default());
    assert!(svg_donut.contains("fill-rule=\"evenodd\""));
    assert!(svg_donut.contains("<text class=\"donut-total\""));
    assert!(svg_donut.contains(">250</text>"));
    assert!(svg_donut.contains(">rev</text>"));
    assert!(svg_donut.contains("<title>Only: 250 (100%)</title>"));

    let spark = ChartModel {
        heading: "Trends".to_owned(),
        show_legend: false,
        content: ChartContent::Sparkline(SparklineChart {
            series: vec![
                SparklineSeries {
                    name: "cpu".to_owned(),
                    values: vec![10.0, 20.0, 15.0, 30.0],
                    min: 10.0,
                    max: 30.0,
                    last: 30.0,
                },
                SparklineSeries {
                    name: "flat".to_owned(),
                    values: vec![5.0],
                    min: 5.0,
                    max: 5.0,
                    last: 5.0,
                },
            ],
        }),
    };
    let svg_spark = render_to_string(Some(&spark), &FormatOptions::default());
    assert!(svg_spark.contains("<polyline class=\"m0\" fill=\"none\""));
    assert!(svg_spark.contains("<polygon class=\"m0\" fill-opacity=\"0.18\""));
    assert!(svg_spark.contains("<circle class=\"m0\""));
    assert!(svg_spark.contains("min 10 / max 30 / last 30"));
    assert!(svg_spark.contains("min 5 / max 5 / last 5"));
    assert!(!svg_spark.contains("height=\"400\""));
    assert!(!svg_spark.contains("NaN"));
}
