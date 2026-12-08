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
        if let Self::Ntile(n) = self {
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
        } else {
            for i in 0..len {
                let rank = match self {
                    Self::RowNumber => i + 1,
                    Self::Rank => part.peer_bounds(i).0 + 1,
                    Self::DenseRank => part.group_index(i) + 1,
                    Self::Ntile(_) => unreachable!(),
                };
                emit(part.input_index(i), rank as u64)?;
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
    for position in 0..len {
        let value = match kind {
            RankingKind::Integer(_) => unreachable!(),
            RankingKind::PercentRank => Value::Float64(percent_rank(part, position)),
            RankingKind::CumeDist => Value::Float64(cume_dist(part, position)),
        };
        results.set(part.input_index(position), column, value)?;
    }
    Ok(())
}

pub(super) fn percent_rank(part: &Partition, position: usize) -> f64 {
    let len = part.len();
    if len <= 1 {
        return 0.0;
    }
    part.peer_bounds(position).0 as f64 / (len - 1) as f64
}

pub(super) fn cume_dist(part: &Partition, position: usize) -> f64 {
    part.peer_bounds(position).1 as f64 / part.len() as f64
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
