/*!
 * The successful-query summary shared by the interactive client and the server log.
 * Both sides format the returned row count and their own elapsed interval through
 * this module, so their wording and precision stay identical.
 */

use std::fmt;
use std::time::Duration;

/**
 * A successful-query summary ready for display without an intermediate `String`.
 * Its fields are private so every construction uses [`summary`].
 */
#[derive(Clone, Copy, Debug)]
pub struct Summary {
    rows: usize,
    elapsed: Duration,
}

/**
 * Build the line `N row(s) in set. Elapsed: S sec.` for a returned row count and
 * an elapsed interval.
 *
 * # Parameters
 *
 * * `rows` - rows returned in the result set, not rows inserted or affected.
 * * `elapsed` - the caller's measurement interval: the client's round trip or the
 *   server's execution and result encoding.
 *
 * # Returns
 *
 * A lightweight display value that writes `row` for exactly one row, `rows`
 * otherwise, and seconds with three decimal places without allocating.
 *
 * # Examples
 *
 * ```text
 * summary(3, Duration::from_millis(2)).to_string() -> "3 rows in set. Elapsed: 0.002 sec."
 * summary(1, Duration::from_micros(1400)).to_string() -> "1 row in set. Elapsed: 0.001 sec."
 * ```
 */
pub fn summary(rows: usize, elapsed: Duration) -> Summary {
    Summary { rows, elapsed }
}

impl fmt::Display for Summary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let noun = if self.rows == 1 { "row" } else { "rows" };
        write!(
            f,
            "{} {noun} in set. Elapsed: {:.3} sec.",
            self.rows,
            self.elapsed.as_secs_f64()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_counts_rows_and_seconds() {
        assert_eq!(
            summary(3, Duration::from_millis(2)).to_string(),
            "3 rows in set. Elapsed: 0.002 sec."
        );
        assert_eq!(
            summary(1, Duration::from_micros(1400)).to_string(),
            "1 row in set. Elapsed: 0.001 sec."
        );
        assert_eq!(
            summary(0, Duration::from_secs(12)).to_string(),
            "0 rows in set. Elapsed: 12.000 sec."
        );
    }
}
