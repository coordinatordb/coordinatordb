use coordinator_expr::{EvalExpr, eval};
use coordinator_types::{Error, ErrorCode, Result, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::runtime::Runtime;

use super::partition::Partition;
use super::{NO_OUTER, WindowOutput};

/** Ranking operations retain their validated arguments for every partition. */
#[derive(Clone, Copy)]
pub(super) enum RankingKind {
    Integer(IntegerRank),
    PercentRank,
    CumeDist,
}

#[derive(Clone, Copy)]
pub(super) enum IntegerRank {
    RowNumber,
    Rank,
    DenseRank,
    Ntile(i64),
}

impl IntegerRank {
    /** Emit each rank at its original input row. NTILE gives the first
     * remainder buckets one extra row, so bucket sizes need computing only once. */
    pub(super) fn write(
        self,
        part: &Partition,
        mut emit: impl FnMut(usize, u64) -> Result<()>,
    ) -> Result<()> {
        let len = part.len();
        match self {
            Self::Ntile(n) => {
                if len == 0 {
                    return Ok(());
                }
                let buckets = usize::try_from(n).unwrap_or(usize::MAX).min(len);
                let width = len / buckets;
                let extra = len % buckets;
                let mut start = 0;
                for bucket in 0..buckets {
                    let end = start + width + usize::from(bucket < extra);
                    for i in start..end {
                        emit(part.input_index(i), (bucket + 1) as u64)?;
                    }
                    start = end;
                }
            }
            Self::RowNumber => {
                for i in 0..len {
                    emit(part.input_index(i), (i + 1) as u64)?;
                }
            }
            Self::Rank => {
                for group in 0..part.num_groups() {
                    let (lo, hi) = part.group_bounds(group);
                    let rank = (lo + 1) as u64;
                    for i in lo..hi {
                        emit(part.input_index(i), rank)?;
                    }
                }
            }
            Self::DenseRank => {
                for group in 0..part.num_groups() {
                    let (lo, hi) = part.group_bounds(group);
                    let rank = (group + 1) as u64;
                    for i in lo..hi {
                        emit(part.input_index(i), rank)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/** Compute one already ordered partition of a ranking function. */
pub(super) fn compute_partition(
    kind: RankingKind,
    part: &Partition,
    column: usize,
    results: &mut dyn WindowOutput,
) -> Result<()> {
    if let RankingKind::Integer(rank) = kind {
        return rank.write(part, |row, value| {
            results.set(row, column, Value::UInt64(value))
        });
    }
    let len = part.len();
    match kind {
        RankingKind::Integer(_) => unreachable!(),
        RankingKind::PercentRank => {
            if len <= 1 {
                for position in 0..len {
                    results.set(part.input_index(position), column, Value::Float64(0.0))?;
                }
            } else {
                let denom = (len - 1) as f64;
                for group in 0..part.num_groups() {
                    let (lo, hi) = part.group_bounds(group);
                    let value = lo as f64 / denom;
                    for position in lo..hi {
                        results.set(part.input_index(position), column, Value::Float64(value))?;
                    }
                }
            }
        }
        RankingKind::CumeDist => {
            let denom = len as f64;
            for group in 0..part.num_groups() {
                let (lo, hi) = part.group_bounds(group);
                let value = hi as f64 / denom;
                for position in lo..hi {
                    results.set(part.input_index(position), column, Value::Float64(value))?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn eval_ntile_n(expression: &EvalExpr, env: Env<'_>, rt: &mut Runtime) -> Result<i64> {
    let value = {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: NO_OUTER,
        };
        eval(expression, NO_OUTER, &mut ctx)?
    };
    match super::integer_value(&value) {
        Some(n) if n >= 1 => Ok(n),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            "argument of ntile must be a positive integer",
        )),
    }
}
