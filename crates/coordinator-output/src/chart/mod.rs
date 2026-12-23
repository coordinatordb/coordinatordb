/*!
 * Chart output format (`chart`) supporting line, area, stacked area, step, bar, stacked bar,
 * scatter, bubble, histogram, boxplot, candlestick, pie, donut, sparkline, and heatmap
 * visualizations rendered as Unicode terminal text or standalone SVG documents.
 */

mod model;
mod svg;
mod text;
mod ticks;

#[cfg(test)]
mod tests;

use std::io::Write;

use coordinator_fileformat::options::{ChartRender, FormatOptions};
use coordinator_fileformat::output::{OutputBatch, OutputState, OutputWriter};
use coordinator_types::Result;

use model::{ChartCollector, ResolvedRender, resolve_render};

pub use model::TerminalContext;

/**
 * Return the HTTP `Content-Type` header for `chart` output given `options`.
 *
 * Returns `"text/plain; charset=UTF-8"` when `options.chart_render` is explicitly
 * [`ChartRender::Text`], and `"image/svg+xml; charset=UTF-8"` for [`ChartRender::Auto`]
 * and [`ChartRender::Svg`].
 */
pub fn content_type_for(options: &FormatOptions) -> &'static str {
    match options.chart_render {
        ChartRender::Text => "text/plain; charset=UTF-8",
        ChartRender::Auto | ChartRender::Svg => "image/svg+xml; charset=UTF-8",
    }
}

/**
 * Streaming chart output writer implementing [`OutputWriter`].
 *
 * Collects result batches into a [`ChartCollector`] while enforcing chart row and
 * cardinality limits, then renders the finalized chart to either terminal text or
 * standalone SVG on [`OutputWriter::finish`].
 */
pub struct ChartWriter<'a> {
    out: &'a mut dyn Write,
    options: FormatOptions,
    ctx: TerminalContext,
    collector: Option<ChartCollector>,
    state: OutputState,
}

impl<'a> ChartWriter<'a> {
    /**
     * Create a new chart output writer targeting `out`.
     *
     * `ctx` supplies terminal detection and dimensions used to resolve `auto` render,
     * color, and text size settings.
     */
    pub fn new(out: &'a mut dyn Write, options: &FormatOptions, ctx: TerminalContext) -> Self {
        Self {
            out,
            options: options.clone(),
            ctx,
            collector: None,
            state: OutputState::default(),
        }
    }
}

impl OutputWriter for ChartWriter<'_> {
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.state.check_open()?;
        let collector = match &mut self.collector {
            Some(existing) => existing,
            slot => {
                let created = ChartCollector::new(batch.columns, &self.options)?;
                slot.insert(created)
            }
        };
        collector.push_batch(batch)
    }

    fn finish(&mut self) -> Result<()> {
        self.state.finish_once(|| {
            let model = match self.collector.take() {
                Some(collector) => collector.finish()?,
                None => None,
            };
            match resolve_render(&self.options, self.ctx) {
                ResolvedRender::Text => {
                    text::render_text(model.as_ref(), &self.options, self.ctx, self.out)?;
                }
                ResolvedRender::Svg => {
                    svg::render_svg(model.as_ref(), &self.options, self.out)?;
                }
            }
            self.out.flush()?;
            Ok(())
        })
    }
}
