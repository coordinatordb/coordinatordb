/*!
 * [`Selector`]: which adjacent parts one merge takes. Every range of at least two
 * adjacent parts that fits the limits and is balanced enough is a candidate. The
 * candidate with the lowest score is merged.
 *
 * A range is balanced enough when the sum of its sizes is at least `base` times its
 * largest part (each size plus a fixed cost of 5 MiB). `base` is 5, lowered toward 2
 * as the table's part count grows from 10 to 50 and as the range's youngest part ages
 * (from 10 seconds to an hour for small ranges, to 30 days for 100 GiB ones), so a
 * table with many parts, or with parts left alone for long, merges less balanced
 * ranges. `OPTIMIZE TABLE` without `FINAL` selects aggressively with `base` 1. The score, `(sum + 5 MiB · count) / (count − 1.9)`, prefers
 * longer ranges of smaller parts; parts at the right end of a range that hold under 1%
 * of its size are left out of it, and a range about as large as the part before it
 * scores up to 25% better, so merges line up with earlier ones.
 *
 * Selection has no row-count limit, forced-merge gate, or stochastic window.
 */

use std::ops::Range;

/** What the selector knows of one part. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    /** Its bytes on disk. */
    pub size: u64,
    /** Seconds since it was written. */
    pub age: u64,
}

/** `merge_selector_base`'s default: the balance a range needs, before it is lowered. */
const MERGE_RATIO: f64 = 5.0;

/** The lowest the age and part count lower the merge ratio to. */
const MIN_MERGE_RATIO: f64 = 2.0;

/** Aggressive OPTIMIZE selection accepts every adjacent range. */
const MERGE_OPTIMIZE_RATIO: f64 = 1.0;

/** `merge_selector_window_size`: only the newest this many parts are looked at. */
const MERGE_WINDOW_SIZE: usize = 1000;

/** The cost of a merge beyond its bytes, added to every part's size: merging small parts is not free. */
const MERGE_PART_OVERHEAD: f64 = (5 * 1024 * 1024) as f64;

/** Sizes at which the age that lowers the merge ratio stops growing with the size. */
const MIN_RELAX_SIZE: f64 = (1024 * 1024) as f64;
const MAX_RELAX_SIZE: f64 = (100u64 * 1024 * 1024 * 1024) as f64;

/** The ages (seconds) between which the ratio is lowered, for the smallest and largest ranges. */
const MIN_RELAX_AGE: f64 = 10.0;
const MAX_RELAX_AGE_SMALL: f64 = 3600.0;
const MAX_RELAX_AGE_LARGE: f64 = (30 * 86400) as f64;

/** The part counts between which the merge ratio is lowered. */
const MIN_RELAX_PARTS: f64 = 10.0;
const MAX_RELAX_PARTS: f64 = 50.0;

/** Parts at a range's right end under this share of its size are left out of it. */
const MERGE_TAIL_CUTOFF: f64 = 0.01;

/** A range at least this share of the size of the part before it can score better... */
const MERGE_ALIGN_RATIO: f64 = 0.9;
/** ...when their sizes differ by under this power of two... */
const MERGE_ALIGN_TOLERANCE: f64 = 0.5;
/** ...by up to this factor, for equal sizes. */
const MERGE_ALIGN_FACTOR: f64 = 0.75;

/** `merge_selector_heuristic_to_lower_max_parts_to_merge_at_once_exponent`. */
const MERGE_PART_LIMIT_POWER: i32 = 5;

/** The score denominator offset that prefers longer ranges. */
const MERGE_SCORE_OFFSET: f64 = 1.9;

/**
 * One selection's limits.
 *
 * # Examples
 *
 * ```ignore
 * let selector = Selector::background(100, 3000, 1 << 30);
 * let parts = [Candidate { size: 1000, age: 0 }; 12];
 * assert_eq!(selector.select(&parts), Some(0..12));
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Selector {
    /** The balance a range needs before age and part count lower it. */
    merge_ratio: f64,
    /** The most parts one merge takes (`max_merge_parts`, at least 2). */
    max_parts: usize,
    /** `part_limit`: near it, merges take fewer parts so more of them finish. */
    part_limit: u64,
    /** The largest sum of the sizes of a merge's parts. */
    max_bytes: u64,
}

impl Selector {
    /** The selection of a background merge, as the engine selects one. */
    pub fn background(max_parts: usize, part_limit: u64, max_bytes: u64) -> Selector {
        Selector {
            merge_ratio: MERGE_RATIO,
            max_parts,
            part_limit,
            max_bytes,
        }
    }

    /**
     * The selection of `OPTIMIZE TABLE` without `FINAL`: any two adjacent parts are
     * balanced enough's aggressive selection.
     */
    pub fn aggressive(max_parts: usize, part_limit: u64, max_bytes: u64) -> Selector {
        Selector {
            merge_ratio: MERGE_OPTIMIZE_RATIO,
            max_parts,
            part_limit,
            max_bytes,
        }
    }

    /**
     * The adjacent parts of `parts` (a table's parts, oldest first) to merge, or `None`
     * when no range is a candidate.
     *
     * # Returns
     *
     * The range of indexes into `parts`, of at least two parts.
     */
    #[cfg(test)]
    pub fn select(&self, parts: &[Candidate]) -> Option<Range<usize>> {
        self.best_in(parts).map(|(_, range)| range)
    }

    /**
     * The adjacent parts of one of `runs` to merge, or `None` when no range is a candidate:
     * each run is a range of indexes into `parts` (a table's parts, oldest first) holding
     * parts that may be merged together, the runs disjoint and in order. A table whose
     * parts are partly being merged already has its other parts in runs between those,
     * and the engine splits them so too (its `PartsRanges`): each run is selected from as
     * a table of its own parts, and the lowest score of all wins.
     *
     * # Returns
     *
     * The range of indexes into `parts`, of at least two parts, inside one run.
     *
     * # Examples
     *
     * ```ignore
     * // Parts 3 and 4 are being merged: the merge comes from 0..3 or 5..12.
     * let range = selector.select_runs(&parts, &[0..3, 5..12]);
     * ```
     */
    pub fn select_runs(&self, parts: &[Candidate], runs: &[Range<usize>]) -> Option<Range<usize>> {
        let mut best: Option<(f64, Range<usize>)> = None;
        for run in runs {
            let Some((score, range)) = self.best_in(&parts[run.clone()]) else {
                continue;
            };
            let range = run.start + range.start..run.start + range.end;
            // As within a run: the lowest score, and of equal ones the range further right.
            if best
                .as_ref()
                .is_none_or(|(s, r)| score < *s || (score == *s && range.start > r.start))
            {
                best = Some((score, range));
            }
        }
        best.map(|(_, range)| range)
    }

    /**
     * The best candidate range of `parts` (a table's parts, or a run of them, oldest
     * first) and its score, or `None` when no range is a candidate.
     */
    fn best_in(&self, parts: &[Candidate]) -> Option<(f64, Range<usize>)> {
        let count = parts.len();
        if count <= 1 {
            return None;
        }
        let max_parts = self.max_parts(count);
        let mut best: Option<(f64, Range<usize>)> = None;
        for begin in count.saturating_sub(MERGE_WINDOW_SIZE)..count {
            let mut sum = parts[begin].size;
            let mut max = parts[begin].size;
            let mut min_age = parts[begin].age;
            for end in begin + 2..=count {
                let part = parts[end - 1];
                sum = sum.saturating_add(part.size);
                max = max.max(part.size);
                min_age = min_age.min(part.age);
                if end - begin > max_parts || sum > self.max_bytes {
                    break;
                }
                if !self.allow(
                    sum as f64,
                    max as f64,
                    min_age as f64,
                    count as f64,
                    end - begin,
                ) {
                    continue;
                }
                let (score, range) = score(parts, begin..end, sum);
                // The lowest score wins; of equal ones, the range further right (younger
                // parts, the likely lower merge level), as the engine's heap orders them.
                if best
                    .as_ref()
                    .is_none_or(|(s, r)| score < *s || (score == *s && range.start > r.start))
                {
                    best = Some((score, range));
                }
            }
        }
        best
    }

    /**
     * The most parts a merge takes in a table of `count` parts: `max_parts`, lowered
     * toward the merge ratio as the count nears `part_limit`, so that more, smaller
     * merges run (`enable_heuristic_to_lower_max_parts_to_merge_at_once`).
     */
    fn max_parts(&self, count: usize) -> usize {
        let count = count as f64;
        let throw = self.part_limit as f64;
        let lowered = if count < self.merge_ratio {
            self.max_parts
        } else if count >= throw {
            (self.merge_ratio as usize).max(2)
        } else {
            let fill = ((count - self.merge_ratio) / (throw - self.merge_ratio))
                .powi(MERGE_PART_LIMIT_POWER);
            ((self.merge_ratio + (self.max_parts as f64 - self.merge_ratio) * (1.0 - fill))
                as usize)
                .max(2)
        };
        lowered.min(self.max_parts)
    }

    /**
     * Whether the range of `size` parts, of sizes summing to `sum` with the largest
     * `max` and the youngest `min_age` seconds old, in a table of `count` parts, is
     * balanced enough to merge.
     */
    fn allow(&self, sum: f64, max: f64, min_age: f64, count: f64, size: usize) -> bool {
        // Logarithmic in the size: ln(1 + x), as the engine computes it.
        let size_normalized = unit(
            (1.0 + sum).ln(),
            (1.0 + MIN_RELAX_SIZE).ln(),
            (1.0 + MAX_RELAX_SIZE).ln(),
        );
        let max_age = lerp(MAX_RELAX_AGE_SMALL, MAX_RELAX_AGE_LARGE, size_normalized);
        let age_normalized = unit(min_age, MIN_RELAX_AGE, max_age);
        let count_normalized = unit(count, MIN_RELAX_PARTS, MAX_RELAX_PARTS);
        // Age and part count only relax the required ratio; aggressive selection (1.0)
        // must never be tightened upward toward `MIN_MERGE_RATIO` (2.0).
        let target = MIN_MERGE_RATIO.min(self.merge_ratio);
        let ratio = lerp(
            self.merge_ratio,
            target,
            (age_normalized + count_normalized).min(1.0),
        );
        (sum + size as f64 * MERGE_PART_OVERHEAD) / (max + MERGE_PART_OVERHEAD) >= ratio
    }
}

/**
 * The score of merging the parts `range` of `parts`, whose sizes sum to `sum` (lower is
 * better), and the range as it is merged: without the parts at its right end that hold
 * under 1% of its size, as long as three parts remain.
 */
fn score(parts: &[Candidate], range: Range<usize>, mut sum: u64) -> (f64, Range<usize>) {
    let Range {
        start: begin,
        mut end,
    } = range;
    while end >= begin + 3 && (parts[end - 1].size as f64) < MERGE_TAIL_CUTOFF * sum as f64 {
        sum -= parts[end - 1].size;
        end -= 1;
    }
    let count = (end - begin) as f64;
    // Merging a range of `count` parts lowers the time-integral of the part count in
    // proportion to `(count - 1) / sum`; 1.9 instead of 1 prefers longer ranges.
    let mut score = (sum as f64 + MERGE_PART_OVERHEAD * count) / (count - MERGE_SCORE_OFFSET);
    let prev = if begin == 0 {
        0.0
    } else {
        parts[begin - 1].size as f64
    };
    if prev > sum as f64 * MERGE_ALIGN_RATIO {
        let difference = (sum as f64 / prev).log2().abs();
        if difference < MERGE_ALIGN_TOLERANCE {
            score *= lerp(MERGE_ALIGN_FACTOR, 1.0, difference / MERGE_ALIGN_TOLERANCE);
        }
    }
    (score, begin..end)
}

/** `value` mapped to `0..=1`: 0 at or below `min`, 1 at or above `max`, linear between. */
fn unit(value: f64, min: f64, max: f64) -> f64 {
    if value <= min {
        0.0
    } else if value >= max {
        1.0
    } else {
        (value - min) / (max - min)
    }
}

/** The point `ratio` of the way from `from` to `to`. */
fn lerp(from: f64, to: f64, ratio: f64) -> f64 {
    from + (to - from) * ratio
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    fn parts(sizes: &[u64]) -> Vec<Candidate> {
        sizes
            .iter()
            .map(|&size| Candidate { size, age: 0 })
            .collect()
    }

    fn background() -> Selector {
        Selector::background(100, 3000, 1 << 30)
    }

    #[test]
    fn equal_parts_merge_all_at_once() {
        assert_eq!(background().select(&parts(&[MIB; 12])), Some(0..12));
        assert_eq!(background().select(&parts(&[MIB])), None);
        assert_eq!(background().select(&[]), None);
    }

    #[test]
    fn too_few_balanced_parts_wait_unless_aggressive() {
        // Four equal parts: (4 · (1 + 5)) / (1 + 5) = 4 < 5.
        let four = parts(&[MIB; 4]);
        assert_eq!(background().select(&four), None);
        assert_eq!(
            Selector::aggressive(100, 3000, u64::MAX).select(&four),
            Some(0..4)
        );
        // Two parts merge only aggressively.
        assert_eq!(
            Selector::aggressive(100, 3000, u64::MAX).select(&parts(&[MIB, MIB])),
            Some(0..2)
        );
    }

    #[test]
    fn a_large_part_is_left_out_of_a_merge_of_small_ones() {
        let mut sizes = vec![10 * 1024 * MIB];
        sizes.extend([MIB; 6]);
        assert_eq!(background().select(&parts(&sizes)), Some(1..7));
    }

    #[test]
    fn the_limits_bound_the_range() {
        assert_eq!(
            Selector::background(5, 3000, u64::MAX)
                .select(&parts(&[MIB; 12]))
                .map(|r| r.len()),
            Some(5)
        );
        // Seven parts fit 7 MiB: the newest seven, as of equal scores the rightmost wins.
        assert_eq!(
            Selector::background(100, 3000, 7 * MIB).select(&parts(&[MIB; 12])),
            Some(5..12)
        );
        assert_eq!(
            Selector::background(100, 3000, MIB).select(&parts(&[MIB; 12])),
            None
        );
    }

    #[test]
    fn tiny_parts_at_the_right_end_are_left_out() {
        // 100 MiB parts and two 100-byte ones: the latter are under 1% of the range.
        let mut sizes = vec![100 * MIB; 5];
        sizes.extend([100, 100]);
        assert_eq!(background().select(&parts(&sizes)), Some(0..5));
    }

    #[test]
    fn age_and_part_count_lower_the_base() {
        // Three equal parts are not balanced enough while young, nor after an hour (a
        // 3 MiB range lowers its base over about three days)...
        assert_eq!(background().select(&parts(&[MIB; 3])), None);
        let aged = |age| {
            [MIB; 3]
                .iter()
                .map(|&size| Candidate { size, age })
                .collect::<Vec<_>>()
        };
        assert_eq!(background().select(&aged(3600)), None);
        // ...but are after 30 days (base 2: (3 · 6) / 6 = 3 >= 2).
        assert_eq!(background().select(&aged(30 * 86400)), Some(0..3));
        // In a table of 50 parts the base is 2, so 1000, 1, 1000 MiB is balanced enough:
        // (2001 + 15) / (1000 + 5) >= 2.
        let mut many = Vec::new();
        for _ in 0..25 {
            many.extend([
                Candidate {
                    size: 1000 * MIB,
                    age: 0,
                },
                Candidate { size: MIB, age: 0 },
            ]);
        }
        let unlimited = Selector::background(100, 3000, u64::MAX);
        assert_eq!(unlimited.select(&many[..6]), None);
        assert!(unlimited.select(&many).is_some());
    }

    // The runs are a slice of ranges, so one run is an array of one range.
    #[test]
    #[allow(clippy::single_range_in_vec_init)]
    fn runs_are_selected_from_apart() {
        let sizes = parts(&[MIB; 12]);
        // The whole table merges at once; split by parts being merged, the larger run wins.
        assert_eq!(background().select_runs(&sizes, &[0..12]), Some(0..12));
        assert_eq!(
            background().select_runs(&sizes, &[0..2, 3..12]),
            Some(3..12)
        );
        // A run too small to be balanced enough gives nothing; so do no runs.
        assert_eq!(background().select_runs(&sizes, &[0..3]), None);
        assert_eq!(background().select_runs(&sizes, &[]), None);
        // Of equal scores the run further right wins.
        assert_eq!(
            Selector::aggressive(100, 3000, u64::MAX).select_runs(&sizes, &[0..2, 10..12]),
            Some(10..12)
        );
    }

    #[test]
    fn near_part_limit_merges_take_fewer_parts() {
        let selector = Selector::background(100, 3000, u64::MAX);
        assert_eq!(selector.max_parts(4), 100);
        assert_eq!(selector.max_parts(3000), 5);
        assert!(selector.max_parts(2900) < 100 && selector.max_parts(2900) > 5);
        assert_eq!(selector.max_parts(100), 99);
    }

    #[test]
    fn aggressive_selection_stays_active_for_aged_unbalanced_parts_and_near_part_limit() {
        let aggressive = Selector::aggressive(100, 3000, u64::MAX);
        // Unbalanced old parts must still be accepted by aggressive OPTIMIZE selection.
        let aged_unbalanced = [
            Candidate {
                size: 10 * 1024 * MIB,
                age: 30 * 86400,
            },
            Candidate {
                size: MIB,
                age: 30 * 86400,
            },
        ];
        assert_eq!(aggressive.select(&aged_unbalanced), Some(0..2));
        // Right below `part_limit`, `max_parts` must not drop below 2 and stall merges.
        assert_eq!(aggressive.max_parts(2999), 2);
        assert_eq!(aggressive.max_parts(3000), 2);
        let near_limit = Selector::aggressive(10, 100, u64::MAX);
        assert!(near_limit.select(&parts(&[MIB; 99])).is_some());
    }
}
