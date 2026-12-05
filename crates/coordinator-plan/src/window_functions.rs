/*! Dedicated window-function signatures, separate from aggregate calls usable with OVER. */

use coordinator_functions::{Arity, canonical_function_name};

/** Ranking computations with no argument expressions. */
#[derive(Debug, Clone, Copy)]
pub(crate) enum Ranking {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
}

/** The binding and execution family of a dedicated window function. */
#[derive(Debug, Clone, Copy)]
pub(crate) enum DedicatedKind {
    Ranking(Ranking),
    Ntile,
    NonNegativeDerivative,
    Offset { lead: bool, in_frame: bool },
    NthValue,
}

/** One registered dedicated window function. */
pub(crate) struct WindowFunctionSpec {
    pub name: &'static str,
    pub arity: Arity,
    pub kind: DedicatedKind,
}

const RANKING: &[(&str, Ranking)] = &[
    ("row_number", Ranking::RowNumber),
    ("rank", Ranking::Rank),
    ("dense_rank", Ranking::DenseRank),
    ("denseRank", Ranking::DenseRank),
    ("percent_rank", Ranking::PercentRank),
    ("percentRank", Ranking::PercentRank),
    ("cume_dist", Ranking::CumeDist),
];

/** Resolve through the central name-case and alias metadata, then return the dedicated spec. */
pub(crate) fn resolve(name: &str) -> Option<WindowFunctionSpec> {
    let canonical = canonical_function_name(name)?;
    if let Some((_, ranking)) = RANKING.iter().find(|(name, _)| *name == canonical) {
        return Some(WindowFunctionSpec {
            name: canonical,
            arity: Arity::Exact(0),
            kind: DedicatedKind::Ranking(*ranking),
        });
    }
    let (arity, kind) = match canonical {
        "ntile" => (Arity::Exact(1), DedicatedKind::Ntile),
        "nonNegativeDerivative" => (Arity::Range(2, 3), DedicatedKind::NonNegativeDerivative),
        "lag" => (
            Arity::Range(1, 3),
            DedicatedKind::Offset {
                lead: false,
                in_frame: false,
            },
        ),
        "lead" => (
            Arity::Range(1, 3),
            DedicatedKind::Offset {
                lead: true,
                in_frame: false,
            },
        ),
        "lagInFrame" => (
            Arity::Range(1, 3),
            DedicatedKind::Offset {
                lead: false,
                in_frame: true,
            },
        ),
        "leadInFrame" => (
            Arity::Range(1, 3),
            DedicatedKind::Offset {
                lead: true,
                in_frame: true,
            },
        ),
        "nth_value" => (Arity::Exact(2), DedicatedKind::NthValue),
        _ => return None,
    };
    Some(WindowFunctionSpec {
        name: canonical,
        arity,
        kind,
    })
}
