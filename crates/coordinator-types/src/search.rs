/*! Shared full-text ranking parameters and reciprocal-rank fusion arithmetic. */

/** Tokenization and normalization applied by one full-text index generation. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TextAnalyzer {
    /** Unicode-aware token boundaries with lowercase normalization. */
    Simple,
}

impl TextAnalyzer {
    pub fn from_name(name: &str) -> Option<Self> {
        name.eq_ignore_ascii_case("simple").then_some(Self::Simple)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Simple => "simple",
        }
    }
}

/** Parameters of one immutable full-text index generation. */
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TextIndexDef {
    pub analyzer: TextAnalyzer,
    pub k1: f64,
    pub b: f64,
}

impl Default for TextIndexDef {
    fn default() -> Self {
        Self {
            analyzer: TextAnalyzer::Simple,
            k1: 1.2,
            b: 0.75,
        }
    }
}

/**
 * Contribution of one one-based result rank to reciprocal-rank fusion.
 *
 * # Returns
 *
 * `Some(1 / (rank_constant + rank))`, or `None` for a zero rank or an overflowing sum.
 */
pub fn reciprocal_rank(rank: u64, rank_constant: u64) -> Option<f64> {
    if rank == 0 {
        return None;
    }
    let denominator = rank_constant.checked_add(rank)?;
    Some(1.0 / denominator as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reciprocal_rank_is_one_based_and_checks_overflow() {
        assert_eq!(reciprocal_rank(1, 60), Some(1.0 / 61.0));
        assert_eq!(reciprocal_rank(0, 60), None);
        assert_eq!(reciprocal_rank(u64::MAX, 1), None);
    }
}
