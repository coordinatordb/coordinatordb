/*!
 * Axis tick generation, value formatting, and heatmap axis binning for the `chart`
 * output format.
 *
 * Numeric axes use 1/2/5 × 10^k steps with compact decimal or scientific labels.
 * Time axes align ticks to civil calendar boundaries (seconds through years) using
 * the proleptic Gregorian helpers in [`coordinator_types::time`].
 * Heatmap axes detect equally-spaced discrete grids, preserve uniform discrete
 * bin sizes below 16 units per tile, and fall back to round-number boundaries.
 */

use std::collections::HashSet;

use coordinator_types::time::{
    CivilDate, SECONDS_PER_DAY, days_from_civil, iso_weekday, split_seconds,
};

/** Maximum magnitude handled cleanly by calendar tick generation (~year ±9999). */
const MAX_CALENDAR_SECS: f64 = 3.15e11;

/** Relative tolerance used when snapping values to step multiples. */
const SNAP_EPS: f64 = 1e-9;

/** Largest integer representable exactly in `f64` with margin for arithmetic. */
const MAX_EXACT_INT_F64: f64 = 4.5e15;

/** One labeled tick mark along an axis, positioned in data coordinates. */
#[derive(Clone, Debug, PartialEq)]
pub struct Tick {
    /** Tick position in the axis's data coordinate space. */
    pub pos: f64,
    /** Human-readable label for the tick mark. */
    pub label: String,
}

/** Calculated axis bounds and ordered tick marks for a numeric or time axis. */
#[derive(Clone, Debug, PartialEq)]
pub struct AxisTicks {
    /** Lower bound of the axis in data coordinates. */
    pub min: f64,
    /** Upper bound of the axis in data coordinates. */
    pub max: f64,
    /** Ordered tick marks spanning `[min, max]`. */
    pub ticks: Vec<Tick>,
}

/**
 * Compute nice axis bounds and round tick marks for a numeric range `[min, max]`.
 *
 * Step sizes are chosen from the 1, 2, 5 × 10^k sequence. When `include_zero` is
 * true, the returned `[min, max]` always includes `0.0` (standard for bar charts).
 *
 * # Returns
 *
 * An [`AxisTicks`] whose `min <= max` covers the input range and whose ticks have
 * concise, artifact-free labels.
 *
 * # Examples
 *
 * ```ignore
 * let axis = numeric_ticks(3.0, 97.0, 6, true);
 * assert_eq!(axis.min, 0.0);
 * assert_eq!(axis.max, 100.0);
 * ```
 */
pub fn numeric_ticks(min: f64, max: f64, target_count: usize, include_zero: bool) -> AxisTicks {
    if !min.is_finite() || !max.is_finite() {
        return AxisTicks {
            min: 0.0,
            max: 1.0,
            ticks: vec![
                Tick {
                    pos: 0.0,
                    label: "0".to_owned(),
                },
                Tick {
                    pos: 1.0,
                    label: "1".to_owned(),
                },
            ],
        };
    }

    let (mut lo, mut hi) = if min <= max { (min, max) } else { (max, min) };
    if include_zero {
        lo = lo.min(0.0);
        hi = hi.max(0.0);
    }

    let target = target_count.max(2);
    let scale = lo.abs().max(hi.abs()).max(1.0);
    if (hi - lo) <= f64::EPSILON * scale * 16.0 {
        if lo == 0.0 && hi == 0.0 {
            let (axis_min, axis_max, ticks) = if include_zero {
                (
                    0.0,
                    1.0,
                    vec![
                        Tick {
                            pos: 0.0,
                            label: "0".to_owned(),
                        },
                        Tick {
                            pos: 1.0,
                            label: "1".to_owned(),
                        },
                    ],
                )
            } else {
                (
                    -1.0,
                    1.0,
                    vec![
                        Tick {
                            pos: -1.0,
                            label: "-1".to_owned(),
                        },
                        Tick {
                            pos: 0.0,
                            label: "0".to_owned(),
                        },
                        Tick {
                            pos: 1.0,
                            label: "1".to_owned(),
                        },
                    ],
                )
            };
            return AxisTicks {
                min: axis_min,
                max: axis_max,
                ticks,
            };
        }
        let pad = nice_step_nearest((lo.abs() * 0.1).max(1e-12));
        lo -= pad;
        hi += pad;
    }

    let span = hi - lo;
    let mut step = nice_step_nearest(span / (target - 1) as f64);
    let max_allowed_ticks = target.saturating_mul(2).clamp(4, 200);

    let (k_min, k_max) = loop {
        let k_min = snap_floor(lo, step);
        let mut k_max = snap_ceil(hi, step);
        if k_max <= k_min {
            k_max = k_min + 1.0;
        }
        let count_f = k_max - k_min + 1.0;
        if count_f <= max_allowed_ticks as f64 {
            break (k_min, k_max);
        }
        let next = next_nice_step(step);
        if !next.is_finite() || next <= step {
            break (k_min, k_max);
        }
        step = next;
    };

    let count = ((k_max - k_min) as usize + 1).min(200);
    let axis_min = normalize_zero(k_min * step, step);
    let axis_max = normalize_zero((k_min + (count - 1) as f64) * step, step);

    let mut ticks = Vec::with_capacity(count);
    for i in 0..count {
        let pos = normalize_zero((k_min + i as f64) * step, step);
        ticks.push(Tick {
            pos,
            label: format_numeric_tick(pos, step),
        });
    }

    AxisTicks {
        min: axis_min,
        max: axis_max,
        ticks,
    }
}

/**
 * Compute calendar-aligned tick marks for a time axis expressed in Unix seconds.
 *
 * When `is_date_only` is true, intervals finer than one day are skipped and labels
 * omit time-of-day components. When timestamps fall outside the Gregorian calendar
 * formatting range (`|secs| > 3.15e11`), this falls back to [`numeric_ticks`].
 *
 * # Returns
 *
 * An [`AxisTicks`] whose ticks lie on round calendar boundaries inside `[min, max]`.
 */
pub fn time_ticks(
    min_secs: f64,
    max_secs: f64,
    target_count: usize,
    is_date_only: bool,
) -> AxisTicks {
    if !min_secs.is_finite()
        || !max_secs.is_finite()
        || min_secs.abs() > MAX_CALENDAR_SECS
        || max_secs.abs() > MAX_CALENDAR_SECS
    {
        return numeric_ticks(min_secs, max_secs, target_count, false);
    }

    let (mut lo, mut hi) = if min_secs <= max_secs {
        (min_secs, max_secs)
    } else {
        (max_secs, min_secs)
    };
    let target = target_count.max(2);

    if (hi - lo) <= 1e-9 {
        let pad = if is_date_only {
            SECONDS_PER_DAY as f64
        } else {
            60.0
        };
        lo -= pad;
        hi += pad;
    }

    let span = hi - lo;

    // Subsecond range for DateTime64 when not date-only.
    if !is_date_only && span < 1.0 {
        return subsecond_time_ticks(lo, hi, target);
    }

    let steps = candidate_time_steps(is_date_only, span);
    let raw_step = span / (target - 1) as f64;

    // Pick the candidate step closest to raw_step (preferring one that yields at least
    // 2 ticks and does not exceed target * 2).
    let mut best_idx = 0usize;
    let mut best_ratio = f64::INFINITY;
    for (idx, step) in steps.iter().enumerate() {
        let dur = step.approx_secs();
        let ratio = if dur >= raw_step {
            dur / raw_step
        } else {
            raw_step / dur
        };
        if ratio < best_ratio {
            best_ratio = ratio;
            best_idx = idx;
        }
    }

    // Generate ticks and adjust step finer/coarser if needed to stay near target_count.
    let mut idx = best_idx;
    let mut positions = generate_calendar_positions(lo, hi, steps[idx]);
    while positions.len() > target.saturating_mul(2).max(4) && idx + 1 < steps.len() {
        idx += 1;
        positions = generate_calendar_positions(lo, hi, steps[idx]);
    }
    while positions.len() < 2 && idx > 0 {
        let finer = generate_calendar_positions(lo, hi, steps[idx - 1]);
        if finer.len() <= target.saturating_mul(3).max(6) {
            idx -= 1;
            positions = finer;
        } else {
            break;
        }
    }

    let chosen_step = steps[idx];
    if positions.is_empty() {
        positions.push(lo);
        if hi > lo {
            positions.push(hi);
        }
    }

    let same_day = same_calendar_day(lo, hi);
    let ticks = positions
        .into_iter()
        .map(|pos| Tick {
            pos,
            label: format_calendar_tick(pos, chosen_step, same_day),
        })
        .collect();

    AxisTicks {
        min: lo,
        max: hi,
        ticks,
    }
}

/**
 * Format a numeric value concisely for bar end labels, tooltips, and heatmap scales.
 *
 * Integers are formatted without `.0`, moderate decimals trim trailing zeros, and
 * magnitudes `>= 1e7` or `< 1e-4` (non-zero) use compact scientific notation.
 */
pub fn format_value(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_owned();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() {
            "inf".to_owned()
        } else {
            "-inf".to_owned()
        };
    }
    if v == 0.0 {
        return "0".to_owned();
    }
    let abs = v.abs();
    if !(1e-4..1e7).contains(&abs) {
        return format_scientific(v, 3);
    }
    if abs < 1e15 && (v - v.round()).abs() <= 1e-9 * abs.max(1.0) {
        return format!("{}", v.round() as i64);
    }
    let decimals = if abs >= 1000.0 {
        1
    } else if abs >= 10.0 {
        2
    } else if abs >= 1.0 {
        3
    } else {
        4
    };
    trim_fixed_decimal(format!("{v:.decimals$}"))
}

/**
 * Format a Unix timestamp in seconds as a human-readable date or date-time string.
 *
 * Falls back to [`format_value`] if `secs` is non-finite or outside calendar bounds.
 */
pub fn format_time_value(secs: f64, is_date_only: bool) -> String {
    if !secs.is_finite() || secs.abs() > MAX_CALENDAR_SECS {
        return format_value(secs);
    }
    let mut whole = secs.floor() as i64;
    if is_date_only {
        let (day, _) = split_seconds(whole);
        return format_civil_date(CivilDate::from_days(day));
    }
    let frac = (secs - (whole as f64)).max(0.0);
    let mut millis = if frac > 1e-6 {
        (frac * 1000.0).round() as u32
    } else {
        0
    };
    // Carry rounded millisecond overflow into the next second/day.
    if millis >= 1000 {
        whole = whole.saturating_add(1);
        millis = 0;
    }
    let (day, sec_of_day) = split_seconds(whole);
    let date = CivilDate::from_days(day);
    let date_str = format_civil_date(date);
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;
    if millis > 0 {
        format!("{date_str} {hour:02}:{minute:02}:{second:02}.{millis:03}")
    } else {
        format!("{date_str} {hour:02}:{minute:02}:{second:02}")
    }
}

/**
 * Binning geometry for one continuous (numeric or time) heatmap axis.
 *
 * When `equal_spacing` is true, each bin represents one equally-spaced discrete
 * coordinate value centered at `min + (i + 0.5) * step`. Otherwise, bin `i` covers
 * the interval `[min + i * step, min + (i + 1) * step)` with ticks placed on tile
 * boundaries.
 */
#[derive(Clone, Debug, PartialEq)]
pub struct HeatmapAxisBins {
    /** Lower edge of bin 0 in coordinate units. */
    pub min: f64,
    /** Upper edge of the last bin (`min + step * count`). */
    pub max: f64,
    /** Width of each bin in coordinate units (always strictly positive). */
    pub step: f64,
    /** Number of bins along this axis (always at least 1). */
    pub count: usize,
    /**
     * True when each tile corresponds to one discrete equally-spaced coordinate value
     * rather than a continuous range.
     */
    pub equal_spacing: bool,
}

impl HeatmapAxisBins {
    /**
     * Compute bin geometry for `values` targeting at most `max_bins` tiles.
     *
     * Rules applied in order:
     * 1. Single distinct value: one centered tile (`equal_spacing = true`).
     * 2. Equally-spaced distinct values whose full grid fits in `max_bins`: one tile
     *    per discrete value (`equal_spacing = true`).
     * 3. Integer-stepped values where each tile spans fewer than 16 units: an integer
     *    multiple of the unit per tile so every tile covers the same number of discrete
     *    values (`equal_spacing = false`).
     * 4. Continuous ranges or >= 16 units per tile: equal bins with round-number (or
     *    calendar-friendly time) boundaries (`equal_spacing = false`).
     */
    pub fn from_values(values: &[f64], max_bins: usize, is_time: bool, is_date_only: bool) -> Self {
        let max_bins = max_bins.max(1);
        let mut data_min = f64::INFINITY;
        let mut data_max = f64::NEG_INFINITY;
        let mut unique_cap = max_bins.saturating_add(2).max(66);
        // Cap set size so high-cardinality streams stay bounded in memory.
        unique_cap = unique_cap.min(4096);
        let mut unique_bits: HashSet<u64> = HashSet::new();
        let mut unique_overflow = false;
        let mut all_int = true;
        let mut first_int: Option<i64> = None;
        let mut int_gcd: u64 = 0;

        for &raw in values {
            if !raw.is_finite() {
                continue;
            }
            let v = if raw == 0.0 { 0.0 } else { raw };
            if v < data_min {
                data_min = v;
            }
            if v > data_max {
                data_max = v;
            }
            if !unique_overflow {
                unique_bits.insert(v.to_bits());
                if unique_bits.len() > unique_cap {
                    unique_overflow = true;
                    unique_bits.clear();
                }
            }
            if all_int {
                if v.abs() <= MAX_EXACT_INT_F64 && (v - v.round()).abs() <= 1e-9 * v.abs().max(1.0)
                {
                    let iv = v.round() as i64;
                    if let Some(base) = first_int {
                        let diff = iv.abs_diff(base);
                        if diff > 0 {
                            int_gcd = gcd_u64(int_gcd, diff);
                        }
                    } else {
                        first_int = Some(iv);
                    }
                } else {
                    all_int = false;
                }
            }
        }

        if !data_min.is_finite() || !data_max.is_finite() {
            return Self {
                min: 0.0,
                max: 1.0,
                step: 1.0,
                count: 1,
                equal_spacing: false,
            };
        }

        if (data_max - data_min) <= f64::EPSILON * data_min.abs().max(1.0) * 16.0 {
            let unit = if is_date_only {
                SECONDS_PER_DAY as f64
            } else {
                1.0
            };
            return Self {
                min: data_min - unit * 0.5,
                max: data_min + unit * 0.5,
                step: unit,
                count: 1,
                equal_spacing: true,
            };
        }

        // 1. Check small unique set for exact equal spacing (covers both integer and
        //    fractional discrete grids such as 0.5, 1.0, 1.5, ...).
        if !unique_overflow && unique_bits.len() >= 2 {
            let mut sorted: Vec<f64> = unique_bits.into_iter().map(f64::from_bits).collect();
            sorted.sort_by(f64::total_cmp);
            if let Some((unit, total_slots)) = detect_uniform_grid(&sorted) {
                if total_slots <= max_bins {
                    let min = sorted[0] - unit * 0.5;
                    return Self {
                        min,
                        max: min + unit * total_slots as f64,
                        step: unit,
                        count: total_slots,
                        equal_spacing: true,
                    };
                }
                if let (Some(&first), Some(&last)) = (sorted.first(), sorted.last())
                    && let Some(bins) = try_small_discrete_multiple(first, last, unit, max_bins)
                {
                    return bins;
                }
            }
        }

        // 2. Check integer-stepped values detected via GCD across all samples.
        if all_int && int_gcd > 0 {
            let unit = int_gcd as f64;
            let total_units = ((data_max - data_min) / unit).round() as usize + 1;
            if total_units <= max_bins {
                let min = data_min - unit * 0.5;
                return Self {
                    min,
                    max: min + unit * total_units as f64,
                    step: unit,
                    count: total_units,
                    equal_spacing: true,
                };
            }
            if let Some(bins) = try_small_discrete_multiple(data_min, data_max, unit, max_bins) {
                return bins;
            }
        }

        // 3. Fall back to equal bins with round-number (or calendar-friendly) boundaries.
        if is_time {
            continuous_time_bins(data_min, data_max, max_bins, is_date_only)
        } else {
            continuous_numeric_bins(data_min, data_max, max_bins)
        }
    }

    /**
     * Map coordinate `v` to its zero-based bin index in `0..self.count`.
     *
     * Values below `self.min` clamp to `0`; values at or above `self.max` clamp to
     * `self.count - 1`.
     */
    pub fn bin_index(&self, v: f64) -> usize {
        if self.count <= 1 || self.step <= 0.0 || !v.is_finite() {
            return 0;
        }
        let raw = ((v - self.min) / self.step + 1e-12).floor();
        if raw <= 0.0 {
            0
        } else if raw >= (self.count - 1) as f64 {
            self.count - 1
        } else {
            raw as usize
        }
    }

    /**
     * Generate labeled ticks aligned to tile centers (when `equal_spacing` is true)
     * or tile boundaries (when `equal_spacing` is false).
     *
     * Every returned [`Tick::pos`] lies in `[self.min, self.max]`.
     */
    pub fn ticks(&self, target_count: usize, is_time: bool, is_date_only: bool) -> Vec<Tick> {
        let target = target_count.max(2);
        let same_day = is_time && same_calendar_day(self.min, self.max);

        if self.equal_spacing {
            let stride = choose_index_stride(self.count, target);
            let mut ticks = Vec::new();
            let mut idx = 0;
            while idx < self.count {
                let pos = normalize_zero(self.min + (idx as f64 + 0.5) * self.step, self.step);
                let label = format_heatmap_tick(
                    pos,
                    self.step * stride as f64,
                    is_time,
                    is_date_only,
                    same_day,
                );
                ticks.push(Tick { pos, label });
                idx += stride;
            }
            return ticks;
        }

        // Tile-boundary ticks at i = 0, stride, 2*stride, ... <= self.count.
        let stride = choose_boundary_stride(self.count, target);
        let mut ticks = Vec::new();
        let mut idx = 0;
        while idx <= self.count {
            let pos = normalize_zero(self.min + idx as f64 * self.step, self.step);
            let label = format_heatmap_tick(
                pos,
                self.step * stride as f64,
                is_time,
                is_date_only,
                same_day,
            );
            ticks.push(Tick { pos, label });
            idx += stride;
        }
        // Include the far edge if it wasn't hit and is far enough from the last tick.
        if let Some(last_idx) = (0..=self.count).step_by(stride).last()
            && last_idx < self.count
            && (self.count - last_idx) * 2 >= stride
        {
            let pos = normalize_zero(self.max, self.step);
            let label = format_heatmap_tick(
                pos,
                self.step * stride as f64,
                is_time,
                is_date_only,
                same_day,
            );
            ticks.push(Tick { pos, label });
        }
        ticks
    }
}

/**
 * Choose the nearest round step from the 1, 2, or 5 × 10^k sequence to `raw`.
 *
 * Non-finite or non-positive inputs fall back to `1.0`.
 */
pub fn nice_step(raw: f64) -> f64 {
    nice_step_nearest(raw)
}

/**
 * Equal-width bin geometry for a 1D [`super::model::HistogramChart`].
 *
 * Bin `i` covers `[min + i * step, min + (i + 1) * step)`, with the last bin inclusive
 * of `max`.
 */
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HistogramEdges {
    /** Lower edge of the first bin. */
    pub min: f64,
    /** Upper edge of the last bin. */
    pub max: f64,
    /** Width of each bin (always strictly positive). */
    pub step: f64,
    /** Number of bins (always at least 1). */
    pub count: usize,
}

impl HistogramEdges {
    /**
     * Compute bin edges covering `[data_min, data_max]`.
     *
     * When `exact_count` is true (explicit `chart_bins > 0`), divides `[data_min, data_max]`
     * into exactly `target_bins.max(1)` equal-width bins unless all values are identical.
     * When `exact_count` is false (auto mode), picks a round 1/2/5 × 10^k bin width via
     * [`nice_step`] and snaps the outer edges to multiples of that step.
     */
    pub fn from_range(data_min: f64, data_max: f64, target_bins: usize, exact_count: bool) -> Self {
        if !data_min.is_finite() || !data_max.is_finite() {
            return Self {
                min: 0.0,
                max: 1.0,
                step: 1.0,
                count: 1,
            };
        }

        let (lo, hi) = if data_min <= data_max {
            (data_min, data_max)
        } else {
            (data_max, data_min)
        };
        let scale = lo.abs().max(hi.abs()).max(1.0);
        if (hi - lo) <= f64::EPSILON * scale * 16.0 {
            let pad = if lo == 0.0 {
                0.5
            } else {
                nice_step((lo.abs() * 0.1).max(1e-12))
            };
            let min = normalize_zero(lo - pad, pad);
            let max = normalize_zero(lo + pad, pad);
            let step = if (max - min).is_finite() && max > min {
                max - min
            } else {
                1.0
            };
            return Self {
                min,
                max: min + step,
                step,
                count: 1,
            };
        }

        if exact_count {
            let count = target_bins.max(1);
            let step = (hi - lo) / count as f64;
            if !step.is_finite() || step <= 0.0 {
                return Self {
                    min: lo,
                    max: hi,
                    step: (hi - lo).max(1.0),
                    count: 1,
                };
            }
            return Self {
                min: normalize_zero(lo, step),
                max: normalize_zero(hi, step),
                step,
                count,
            };
        }

        let target = target_bins.clamp(5, 40);
        let span = hi - lo;
        let mut step = nice_step(span / target as f64);
        let (mut k_min, mut k_max) = loop {
            let k_min = snap_floor(lo, step);
            let mut k_max = snap_ceil(hi, step);
            if k_max <= k_min {
                k_max = k_min + 1.0;
            }
            if (k_max - k_min) <= 40.0 {
                break (k_min, k_max);
            }
            let next = next_nice_step(step);
            if !next.is_finite() || next <= step {
                break (k_min, k_max);
            }
            step = next;
        };
        // If rounding up the bin step produced fewer than 5 bins, step down while staying <= 40.
        while (k_max - k_min) < 5.0 {
            let prev = prev_nice_step(step);
            if !prev.is_finite() || prev <= 0.0 || prev >= step {
                break;
            }
            let p_min = snap_floor(lo, prev);
            let p_max = snap_ceil(hi, prev);
            if (p_max - p_min) > 40.0 {
                break;
            }
            step = prev;
            k_min = p_min;
            k_max = p_max;
        }
        let count = ((k_max - k_min) as usize).clamp(1, 64);
        let min = normalize_zero(k_min * step, step);
        let max = normalize_zero(min + step * count as f64, step);
        Self {
            min,
            max,
            step,
            count,
        }
    }

    /** Map value `v` to its zero-based bin index in `0..self.count`. */
    pub fn bin_index(&self, v: f64) -> usize {
        if self.count <= 1 || self.step <= 0.0 || !v.is_finite() {
            return 0;
        }
        let raw = ((v - self.min) / self.step + 1e-12).floor();
        if raw <= 0.0 {
            0
        } else if raw >= (self.count - 1) as f64 {
            self.count - 1
        } else {
            raw as usize
        }
    }

    /** Return `(start, end)` boundaries for bin `idx`. */
    pub fn bin_bounds(&self, idx: usize) -> (f64, f64) {
        let start = normalize_zero(self.min + idx as f64 * self.step, self.step);
        let end = if idx + 1 >= self.count {
            normalize_zero(self.max, self.step)
        } else {
            normalize_zero(self.min + (idx + 1) as f64 * self.step, self.step)
        };
        (start, end)
    }
}

/* -------------------------------------------------------------------------- */
/* Numeric step & label helpers                                               */
/* -------------------------------------------------------------------------- */

/** Choose the nearest 1, 2, or 5 × 10^k step to `raw`. */
fn nice_step_nearest(raw: f64) -> f64 {
    if !raw.is_finite() || raw <= 0.0 {
        return 1.0;
    }
    let exp = raw.log10().floor();
    let pow10 = 10f64.powf(exp);
    if !pow10.is_finite() || pow10 == 0.0 {
        return raw;
    }
    let frac = raw / pow10;
    let nice = if frac <= 1.5 {
        1.0
    } else if frac <= 3.0 {
        2.0
    } else if frac <= 7.0 {
        5.0
    } else {
        10.0
    };
    nice * pow10
}

/** Choose the smallest 1, 2, or 5 × 10^k step that is `>= raw`. */
fn nice_step_ceil(raw: f64) -> f64 {
    if !raw.is_finite() || raw <= 0.0 {
        return 1.0;
    }
    let exp = raw.log10().floor();
    let pow10 = 10f64.powf(exp);
    if !pow10.is_finite() || pow10 == 0.0 {
        return raw;
    }
    let frac = raw / pow10;
    let nice = if frac <= 1.0 + 1e-12 {
        1.0
    } else if frac <= 2.0 + 1e-12 {
        2.0
    } else if frac <= 5.0 + 1e-12 {
        5.0
    } else {
        10.0
    };
    nice * pow10
}

/** Advance a 1, 2, or 5 × 10^k step to the next step in the sequence. */
fn next_nice_step(step: f64) -> f64 {
    if !step.is_finite() || step <= 0.0 {
        return 1.0;
    }
    let exp = step.log10().floor();
    let pow10 = 10f64.powf(exp);
    let frac = step / pow10;
    let next = if frac < 1.5 {
        2.0
    } else if frac < 3.5 {
        5.0
    } else {
        10.0
    };
    next * pow10
}

/** Step a 1, 2, or 5 × 10^k step down to the previous step in the sequence. */
fn prev_nice_step(step: f64) -> f64 {
    if !step.is_finite() || step <= 0.0 {
        return 1.0;
    }
    let exp = step.log10().floor();
    let pow10 = 10f64.powf(exp);
    let frac = step / pow10;
    let prev = if frac > 7.5 {
        5.0
    } else if frac > 3.5 {
        2.0
    } else if frac > 1.5 {
        1.0
    } else {
        0.5
    };
    prev * pow10
}

fn snap_floor(v: f64, step: f64) -> f64 {
    let q = (v / step).floor();
    if ((q + 1.0) * step - v).abs() <= step * SNAP_EPS {
        q + 1.0
    } else {
        q
    }
}

fn snap_ceil(v: f64, step: f64) -> f64 {
    let q = (v / step).ceil();
    if (v - (q - 1.0) * step).abs() <= step * SNAP_EPS {
        q - 1.0
    } else {
        q
    }
}

fn normalize_zero(v: f64, step: f64) -> f64 {
    if v.abs() <= step * SNAP_EPS || v == 0.0 {
        0.0
    } else {
        v
    }
}

fn format_numeric_tick(v: f64, step: f64) -> String {
    if v == 0.0 {
        return "0".to_owned();
    }
    let abs = v.abs();
    if !(1e-4..1e7).contains(&abs) {
        return format_scientific(v, 3);
    }
    let decimals = if step >= 1.0 {
        // Handle non-integer steps > 1 (e.g. 1.5) cleanly.
        if (step - step.round()).abs() <= 1e-9 {
            0
        } else {
            2
        }
    } else if step > 0.0 {
        ((-step.log10().floor()).max(0.0) as usize).min(10)
    } else {
        2
    };
    let formatted = format!("{v:.decimals$}");
    if decimals == 0 {
        if formatted == "-0" {
            "0".to_owned()
        } else {
            formatted
        }
    } else {
        trim_fixed_decimal(formatted)
    }
}

fn format_scientific(v: f64, max_frac_digits: usize) -> String {
    let raw = format!("{v:.max_frac_digits$e}");
    let Some((mantissa, exp)) = raw.split_once('e') else {
        return raw;
    };
    let clean_mantissa = trim_fixed_decimal(mantissa.to_owned());
    let clean_exp = exp.strip_prefix('+').unwrap_or(exp);
    format!("{clean_mantissa}e{clean_exp}")
}

fn trim_fixed_decimal(mut s: String) -> String {
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    if s == "-0" { "0".to_owned() } else { s }
}

/* -------------------------------------------------------------------------- */
/* Calendar-aligned time tick helpers                                         */
/* -------------------------------------------------------------------------- */

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimeStep {
    Seconds(i64),
    Minutes(i64),
    Hours(i64),
    Days(i64),
    Months(i32),
    Years(i32),
}

impl TimeStep {
    fn approx_secs(self) -> f64 {
        match self {
            Self::Seconds(n) => n as f64,
            Self::Minutes(n) => (n * 60) as f64,
            Self::Hours(n) => (n * 3600) as f64,
            Self::Days(n) => (n * SECONDS_PER_DAY) as f64,
            Self::Months(n) => (n as f64) * 30.4375 * (SECONDS_PER_DAY as f64),
            Self::Years(n) => (n as f64) * 365.25 * (SECONDS_PER_DAY as f64),
        }
    }
}

fn candidate_time_steps(is_date_only: bool, span_secs: f64) -> Vec<TimeStep> {
    let mut steps = Vec::with_capacity(32);
    if !is_date_only {
        for s in [1, 5, 10, 15, 30] {
            steps.push(TimeStep::Seconds(s));
        }
        for m in [1, 5, 10, 15, 30] {
            steps.push(TimeStep::Minutes(m));
        }
        for h in [1, 2, 3, 6, 12] {
            steps.push(TimeStep::Hours(h));
        }
    }
    for d in [1, 2, 7, 14] {
        steps.push(TimeStep::Days(d));
    }
    for m in [1, 2, 3, 6] {
        steps.push(TimeStep::Months(m));
    }
    for y in [1, 2, 5, 10, 20, 50, 100] {
        steps.push(TimeStep::Years(y));
    }
    // Extend beyond 100-year steps if the time span covers centuries or millennia.
    let span_years = span_secs / (365.25 * SECONDS_PER_DAY as f64);
    let mut y = 200;
    while (y as f64) < span_years && y <= 10_000 {
        steps.push(TimeStep::Years(y));
        y = next_nice_year_step(y);
    }
    steps
}

fn next_nice_year_step(y: i32) -> i32 {
    let step = next_nice_step(y as f64).round() as i32;
    step.max(y + 1)
}

fn generate_calendar_positions(min_secs: f64, max_secs: f64, step: TimeStep) -> Vec<f64> {
    const MAX_GENERATED: usize = 512;
    let lo = min_secs.ceil() as i64;
    let hi = max_secs.floor() as i64;
    if lo > hi {
        return Vec::new();
    }

    let mut out = Vec::new();
    match step {
        TimeStep::Seconds(n) => {
            let mut cur = align_up_i64(lo, n);
            while cur <= hi && out.len() < MAX_GENERATED {
                out.push(cur as f64);
                cur = cur.saturating_add(n);
            }
        }
        TimeStep::Minutes(n) => {
            let stride = n * 60;
            let mut cur = align_up_i64(lo, stride);
            while cur <= hi && out.len() < MAX_GENERATED {
                out.push(cur as f64);
                cur = cur.saturating_add(stride);
            }
        }
        TimeStep::Hours(n) => {
            let stride = n * 3600;
            let mut cur = align_up_i64(lo, stride);
            while cur <= hi && out.len() < MAX_GENERATED {
                out.push(cur as f64);
                cur = cur.saturating_add(stride);
            }
        }
        TimeStep::Days(n) => {
            let (first_day, sec_of_day) = split_seconds(lo);
            let mut day = if sec_of_day == 0 {
                first_day
            } else {
                first_day + 1
            };
            if n == 7 || n == 14 {
                // Align weekly and biweekly ticks to Mondays (ISO weekday 1).
                let wd = iso_weekday(day) as i64;
                day += (8 - wd) % 7;
            } else if n == 2 {
                day = align_up_i64(day, 2);
            }
            while out.len() < MAX_GENERATED {
                let ts = day.saturating_mul(SECONDS_PER_DAY);
                if ts > hi {
                    break;
                }
                if ts >= lo {
                    out.push(ts as f64);
                }
                day = day.saturating_add(n);
            }
        }
        TimeStep::Months(n) => {
            let (first_day, _) = split_seconds(lo);
            let start = CivilDate::from_days(first_day);
            let mut year = start.year;
            let zero_month = (start.month as i32) - 1;
            let mut month = (zero_month / n) * n + 1;
            while out.len() < MAX_GENERATED {
                let ts = days_from_civil(year as i64, month as i64, 1) * SECONDS_PER_DAY;
                if ts > hi {
                    break;
                }
                if ts >= lo {
                    out.push(ts as f64);
                }
                month += n;
                while month > 12 {
                    month -= 12;
                    year += 1;
                }
            }
        }
        TimeStep::Years(n) => {
            let (first_day, _) = split_seconds(lo);
            let start = CivilDate::from_days(first_day);
            let mut year = start.year.div_euclid(n) * n;
            while out.len() < MAX_GENERATED {
                let ts = days_from_civil(year as i64, 1, 1) * SECONDS_PER_DAY;
                if ts > hi {
                    break;
                }
                if ts >= lo {
                    out.push(ts as f64);
                }
                year = year.saturating_add(n);
            }
        }
    }
    out
}

fn subsecond_time_ticks(lo: f64, hi: f64, target: usize) -> AxisTicks {
    let span = hi - lo;
    let step = nice_step_nearest(span / (target - 1) as f64).min(0.5);
    let decimals = ((-step.log10().floor()).max(1.0) as usize).min(6);
    let k_min = snap_ceil(lo, step);
    let k_max = snap_floor(hi, step);
    let scale = 10_i64.pow(decimals as u32);
    let mut ticks = Vec::new();
    let count = ((k_max - k_min) as isize + 1).clamp(0, 64) as usize;
    for i in 0..count {
        let pos = (k_min + i as f64) * step;
        let mut whole = pos.floor() as i64;
        let mut sub = ((pos - whole as f64).max(0.0) * scale as f64).round() as i64;
        // Carry rounded fractional overflow so f64 rounding just below an integer second
        // never prints mangled labels like "22:13:191.0000".
        if sub >= scale {
            whole = whole.saturating_add(1);
            sub = 0;
        }
        let (_, sec_of_day) = split_seconds(whole);
        let hour = sec_of_day / 3600;
        let minute = (sec_of_day % 3600) / 60;
        let second = sec_of_day % 60;
        ticks.push(Tick {
            pos,
            label: format!("{hour:02}:{minute:02}:{second:02}.{sub:0decimals$}"),
        });
    }
    if ticks.is_empty() {
        ticks.push(Tick {
            pos: lo,
            label: format_time_value(lo, false),
        });
    }
    AxisTicks {
        min: lo,
        max: hi,
        ticks,
    }
}

fn same_calendar_day(lo: f64, hi: f64) -> bool {
    if !lo.is_finite()
        || !hi.is_finite()
        || lo.abs() > MAX_CALENDAR_SECS
        || hi.abs() > MAX_CALENDAR_SECS
    {
        return false;
    }
    let (d0, _) = split_seconds(lo.floor() as i64);
    let (d1, _) = split_seconds(hi.floor() as i64);
    d0 == d1
}

fn format_calendar_tick(secs: f64, step: TimeStep, same_day: bool) -> String {
    let whole = secs.round() as i64;
    let (day, sec_of_day) = split_seconds(whole);
    let date = CivilDate::from_days(day);
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;

    match step {
        TimeStep::Years(_) => format_year(date.year),
        TimeStep::Months(_) => format!("{}-{:02}", format_year(date.year), date.month),
        TimeStep::Days(_) => format_civil_date(date),
        TimeStep::Hours(_) | TimeStep::Minutes(_) => {
            if same_day {
                format!("{hour:02}:{minute:02}")
            } else {
                format!("{:02}-{:02} {hour:02}:{minute:02}", date.month, date.day)
            }
        }
        TimeStep::Seconds(_) => {
            if same_day {
                format!("{hour:02}:{minute:02}:{second:02}")
            } else {
                format!(
                    "{:02}-{:02} {hour:02}:{minute:02}:{second:02}",
                    date.month, date.day
                )
            }
        }
    }
}

fn format_civil_date(date: CivilDate) -> String {
    format!(
        "{}-{:02}-{:02}",
        format_year(date.year),
        date.month,
        date.day
    )
}

fn format_year(year: i32) -> String {
    if year < 0 {
        format!("-{:04}", year.unsigned_abs())
    } else {
        format!("{year:04}")
    }
}

fn align_up_i64(value: i64, step: i64) -> i64 {
    let rem = value.rem_euclid(step);
    if rem == 0 {
        value
    } else {
        value.saturating_add(step - rem)
    }
}

/* -------------------------------------------------------------------------- */
/* Heatmap binning helpers                                                    */
/* -------------------------------------------------------------------------- */

fn gcd_u64(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/**
 * Check whether sorted unique coordinates lie on a uniform grid of step `d`.
 *
 * Returns `Some((step, total_grid_slots))` when every gap is an integer multiple of
 * the smallest positive gap `d` (within relative tolerance `1e-6`).
 */
fn detect_uniform_grid(sorted: &[f64]) -> Option<(f64, usize)> {
    if sorted.len() < 2 {
        return None;
    }
    let mut min_gap = f64::INFINITY;
    for pair in sorted.windows(2) {
        let gap = pair[1] - pair[0];
        if gap > 0.0 && gap < min_gap {
            min_gap = gap;
        }
    }
    if !min_gap.is_finite() || min_gap <= 0.0 {
        return None;
    }
    let origin = sorted[0];
    let last = *sorted.last()?;
    let span_slots = (last - origin) / min_gap;
    if !span_slots.is_finite() || span_slots > 1e9 {
        return None;
    }
    for &v in &sorted[1..] {
        let ratio = (v - origin) / min_gap;
        if (ratio - ratio.round()).abs() > 1e-6 * ratio.abs().max(1.0) {
            return None;
        }
    }
    Some((min_gap, span_slots.round() as usize + 1))
}

/**
 * When discrete `unit`-stepped values exceed `max_bins` and each bin would span
 * fewer than 16 units, choose an integer multiple `k * unit` (`2..16`) per bin so
 * every tile covers the exact same number of discrete values.
 */
fn try_small_discrete_multiple(
    data_min: f64,
    data_max: f64,
    unit: f64,
    max_bins: usize,
) -> Option<HeatmapAxisBins> {
    let total_units = ((data_max - data_min) / unit).round() as usize + 1;
    if total_units <= max_bins {
        return None;
    }
    let min_k = total_units.div_ceil(max_bins);
    if min_k >= 16 {
        return None;
    }

    // Prefer aligning the lower boundary to a multiple of k * unit when it still fits
    // within max_bins without pushing k to >= 16.
    let min_u = (data_min / unit).round() as i64;
    let max_u = (data_max / unit).round() as i64;
    if (data_min - min_u as f64 * unit).abs() <= unit * 1e-6 {
        for k in min_k..16 {
            let k_i64 = k as i64;
            let start_u = min_u.div_euclid(k_i64) * k_i64;
            let count = ((max_u - start_u) / k_i64 + 1) as usize;
            if count <= max_bins {
                let step = k as f64 * unit;
                let min = start_u as f64 * unit;
                return Some(HeatmapAxisBins {
                    min,
                    max: min + step * count as f64,
                    step,
                    count,
                    equal_spacing: false,
                });
            }
        }
    }

    // Fall back to anchoring at data_min with k = min_k (< 16).
    let step = min_k as f64 * unit;
    let count = total_units.div_ceil(min_k);
    Some(HeatmapAxisBins {
        min: data_min,
        max: data_min + step * count as f64,
        step,
        count,
        equal_spacing: false,
    })
}

fn continuous_numeric_bins(data_min: f64, data_max: f64, max_bins: usize) -> HeatmapAxisBins {
    let span = data_max - data_min;
    let mut step = nice_step_ceil(span / max_bins as f64);
    let (k_min, k_max) = loop {
        let k_min = snap_floor(data_min, step);
        let mut k_max = snap_ceil(data_max, step);
        if k_max <= k_min {
            k_max = k_min + 1.0;
        }
        let count_f = k_max - k_min;
        if count_f <= max_bins as f64 {
            break (k_min, k_max);
        }
        let next = next_nice_step(step);
        if !next.is_finite() || next <= step {
            break (k_min, k_max);
        }
        step = next;
    };
    let count = ((k_max - k_min) as usize).max(1);
    let min = normalize_zero(k_min * step, step);
    let max = normalize_zero(min + step * count as f64, step);
    HeatmapAxisBins {
        min,
        max,
        step,
        count,
        equal_spacing: false,
    }
}

fn continuous_time_bins(
    data_min: f64,
    data_max: f64,
    max_bins: usize,
    is_date_only: bool,
) -> HeatmapAxisBins {
    const TIME_BIN_STEPS: &[f64] = &[
        0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 15.0, 30.0,
        60.0, 120.0, 300.0, 600.0, 900.0, 1800.0, 3600.0, 7200.0, 10800.0, 21600.0, 43200.0,
        86400.0, 172800.0, 604800.0, 1209600.0, 2592000.0, 7776000.0, 15552000.0, 31536000.0,
    ];

    let min_allowed = if is_date_only {
        SECONDS_PER_DAY as f64
    } else {
        0.0
    };
    for &step in TIME_BIN_STEPS {
        if step < min_allowed {
            continue;
        }
        // Align weekly/biweekly boundaries to Monday (1970-01-01 was Thursday = +3 days).
        let phase = if (step - 604800.0).abs() < 1.0 || (step - 1209600.0).abs() < 1.0 {
            4.0 * SECONDS_PER_DAY as f64
        } else {
            0.0
        };
        let k_min = snap_floor(data_min - phase, step);
        let mut k_max = snap_ceil(data_max - phase, step);
        if k_max <= k_min {
            k_max = k_min + 1.0;
        }
        let count_f = k_max - k_min;
        if count_f <= max_bins as f64 {
            let count = (count_f as usize).max(1);
            let min = phase + k_min * step;
            return HeatmapAxisBins {
                min,
                max: min + step * count as f64,
                step,
                count,
                equal_spacing: false,
            };
        }
    }

    // Multi-year spans larger than 1 year per bin: align in day multiples.
    let day_bins = continuous_numeric_bins(
        data_min / SECONDS_PER_DAY as f64,
        data_max / SECONDS_PER_DAY as f64,
        max_bins,
    );
    HeatmapAxisBins {
        min: day_bins.min * SECONDS_PER_DAY as f64,
        max: day_bins.max * SECONDS_PER_DAY as f64,
        step: day_bins.step * SECONDS_PER_DAY as f64,
        count: day_bins.count,
        equal_spacing: false,
    }
}

fn choose_index_stride(count: usize, target: usize) -> usize {
    if count <= target {
        return 1;
    }
    let raw = count.div_ceil(target);
    // Snap to a visually pleasant integer stride when > 3.
    const NICE_STRIDES: &[usize] = &[1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 24, 25, 30, 50, 100];
    for &s in NICE_STRIDES {
        if s >= raw {
            return s;
        }
    }
    nice_step_ceil(raw as f64).round() as usize
}

fn choose_boundary_stride(count: usize, target: usize) -> usize {
    if count < target {
        return 1;
    }
    let intervals = target.saturating_sub(1).max(1);
    count.div_ceil(intervals).max(1)
}

fn format_heatmap_tick(
    pos: f64,
    tick_step: f64,
    is_time: bool,
    is_date_only: bool,
    same_day: bool,
) -> String {
    if !is_time || pos.abs() > MAX_CALENDAR_SECS {
        return format_numeric_tick(pos, tick_step);
    }
    let step = if is_date_only || tick_step >= SECONDS_PER_DAY as f64 {
        if tick_step >= 360.0 * SECONDS_PER_DAY as f64 {
            TimeStep::Years(1)
        } else if tick_step >= 28.0 * SECONDS_PER_DAY as f64 {
            TimeStep::Months(1)
        } else {
            TimeStep::Days(1)
        }
    } else if tick_step >= 60.0 {
        TimeStep::Minutes(1)
    } else {
        TimeStep::Seconds(1)
    };
    format_calendar_tick(pos, step, same_day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_ticks_pick_round_bounds_and_clean_labels() {
        let axis = numeric_ticks(3.0, 97.0, 6, true);
        assert_eq!(axis.min, 0.0);
        assert_eq!(axis.max, 100.0);
        let labels: Vec<&str> = axis.ticks.iter().map(|t| t.label.as_str()).collect();
        assert_eq!(labels, vec!["0", "20", "40", "60", "80", "100"]);

        let small = numeric_ticks(0.0, 0.5, 6, false);
        let labels: Vec<&str> = small.ticks.iter().map(|t| t.label.as_str()).collect();
        assert_eq!(labels, vec!["0", "0.1", "0.2", "0.3", "0.4", "0.5"]);

        let sci = numeric_ticks(0.0, 5e8, 6, true);
        assert_eq!(sci.ticks.last().unwrap().label, "5e8");
    }

    #[test]
    fn time_ticks_align_to_calendar_boundaries() {
        let start = (days_from_civil(2024, 1, 1) * SECONDS_PER_DAY) as f64;
        let end = (days_from_civil(2024, 1, 8) * SECONDS_PER_DAY) as f64;
        let axis = time_ticks(start, end, 8, true);
        assert_eq!(axis.ticks.first().unwrap().label, "2024-01-01");
        assert_eq!(axis.ticks.last().unwrap().label, "2024-01-08");
        assert_eq!(axis.ticks.len(), 8);

        let month_end = (days_from_civil(2024, 7, 1) * SECONDS_PER_DAY) as f64;
        let months = time_ticks(start, month_end, 7, true);
        assert_eq!(months.ticks.first().unwrap().label, "2024-01");
        assert_eq!(months.ticks.last().unwrap().label, "2024-07");

        let day_end = start + 12.0 * 3600.0;
        let hours = time_ticks(start, day_end, 5, false);
        assert_eq!(hours.ticks.first().unwrap().label, "00:00");
        assert_eq!(hours.ticks.last().unwrap().label, "12:00");
    }

    #[test]
    fn heatmap_bins_detect_equal_spacing_and_small_integer_multiples() {
        // Hours 0..23 fit in 30 tiles -> one tile per hour.
        let hours: Vec<f64> = (0..24).map(f64::from).collect();
        let bins = HeatmapAxisBins::from_values(&hours, 30, false, false);
        assert!(bins.equal_spacing);
        assert_eq!(bins.count, 24);
        assert_eq!(bins.step, 1.0);
        assert_eq!(bins.bin_index(0.0), 0);
        assert_eq!(bins.bin_index(23.0), 23);

        // 48 discrete integers in 20 tiles -> 3 units per tile (< 16), 16 equal tiles.
        let ints: Vec<f64> = (0..48).map(f64::from).collect();
        let grouped = HeatmapAxisBins::from_values(&ints, 20, false, false);
        assert!(!grouped.equal_spacing);
        assert_eq!(grouped.step, 3.0);
        assert_eq!(grouped.count, 16);
        assert_eq!(grouped.min, 0.0);
        assert_eq!(grouped.max, 48.0);
        assert_eq!(grouped.bin_index(0.0), 0);
        assert_eq!(grouped.bin_index(2.0), 0);
        assert_eq!(grouped.bin_index(3.0), 1);
        assert_eq!(grouped.bin_index(47.0), 15);

        // 1000 integers in 20 tiles (>= 16 units/tile) -> round-number boundaries.
        let large: Vec<f64> = (0..=1000).map(f64::from).collect();
        let rounded = HeatmapAxisBins::from_values(&large, 20, false, false);
        assert!(!rounded.equal_spacing);
        assert_eq!(rounded.step, 50.0);
        assert_eq!(rounded.min, 0.0);
        assert_eq!(rounded.max, 1000.0);
        assert_eq!(rounded.count, 20);
    }

    #[test]
    fn format_value_handles_integers_decimals_and_scientific() {
        assert_eq!(format_value(0.0), "0");
        assert_eq!(format_value(-0.0), "0");
        assert_eq!(format_value(42.0), "42");
        assert_eq!(format_value(12.5), "12.5");
        assert_eq!(format_value(1.5e7), "1.5e7");
        assert_eq!(format_value(5e-5), "5e-5");
    }

    #[test]
    fn histogram_edges_support_auto_nice_steps_explicit_bins_and_constant_values() {
        let auto = HistogramEdges::from_range(3.0, 97.0, 10, false);
        assert_eq!(auto.min, 0.0);
        assert_eq!(auto.max, 100.0);
        assert_eq!(auto.step, 10.0);
        assert_eq!(auto.count, 10);
        assert_eq!(auto.bin_index(0.0), 0);
        assert_eq!(auto.bin_index(99.9), 9);
        assert_eq!(auto.bin_index(100.0), 9);

        let exact = HistogramEdges::from_range(0.0, 10.0, 4, true);
        assert_eq!(exact.count, 4);
        assert_eq!(exact.step, 2.5);
        assert_eq!(exact.bin_bounds(0), (0.0, 2.5));
        assert_eq!(exact.bin_bounds(3), (7.5, 10.0));

        let constant = HistogramEdges::from_range(5.0, 5.0, 10, false);
        assert_eq!(constant.count, 1);
        assert!(constant.min < 5.0 && constant.max > 5.0);
        assert_eq!(constant.bin_index(5.0), 0);
    }

    #[test]
    fn time_formatting_carries_subsecond_rounding_into_next_second() {
        assert_eq!(format_time_value(0.9996, false), "1970-01-01 00:00:01");
        assert_eq!(
            format_time_value(86_399.999_9, false),
            "1970-01-02 00:00:00"
        );
        assert_eq!(format_time_value(0.0001, false), "1970-01-01 00:00:00");
        assert_eq!(format_time_value(12.345, false), "1970-01-01 00:00:12.345");

        // Modern Unix timestamp with sub-millisecond ticks where k * step can land
        // slightly below an integer second in f64.
        let axis = time_ticks(1_700_000_000.0, 1_700_000_000.001, 6, false);
        assert!(!axis.ticks.is_empty());
        assert_eq!(axis.ticks[0].label, "22:13:20.0000");
        for tick in &axis.ticks {
            assert_eq!(tick.label.len(), "HH:MM:SS.ffff".len(), "{}", tick.label);
            assert!(tick.label.starts_with("22:13:20."), "{}", tick.label);
        }
    }
}
