/*!
 * Generated-column evaluation for scans and INSERT. ALIAS columns have no stored
 * value; scans evaluate only the requested dependency closure. INSERT fills stored
 * defaults and REALIZED columns, evaluating ALIAS inputs only when needed.
 *
 * The generation programs themselves ([`GeneratedProgram`]) are bound once by the
 * planner and carried on [`Plan::generated`](coordinator_plan::Plan); an operator looks
 * its table's programs up with
 * [`Plan::generated_programs`](coordinator_plan::Plan::generated_programs) and passes the
 * slice here. INSERT receives dependency-ordered [`RowFill`] programs instead. Both
 * paths evaluate bound expressions against a logical row without changing the plan.
 */

use std::borrow::Cow;

use coordinator_expr::eval;
use coordinator_plan::{GeneratedProgram, RowFill};
use coordinator_types::{Result, Value};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::runtime::Runtime;

/** A scan's requested ALIAS programs and their physical column dependencies. */
pub(crate) struct GeneratedRead<'a> {
    pub columns: Option<Cow<'a, [usize]>>,
    programs: Vec<&'a GeneratedProgram>,
}

impl<'a> GeneratedRead<'a> {
    /** Whether this scan needs no ALIAS evaluation on its row path. */
    pub fn is_empty(&self) -> bool {
        self.programs.is_empty()
    }

    /**
     * Resolve dependencies once per scan. Programs are in dependency order, so the
     * reverse pass discovers each required ALIAS before visiting its dependencies.
     * REALIZED columns are read from storage; their expressions are not expanded.
     */
    pub fn new(
        programs: &'a [GeneratedProgram],
        columns: Option<&'a [usize]>,
        width: usize,
    ) -> Self {
        if !programs.iter().any(GeneratedProgram::is_virtual) {
            return Self {
                columns: columns.map(Cow::Borrowed),
                programs: Vec::new(),
            };
        }
        let mut needed = vec![columns.is_none(); width];
        if let Some(columns) = columns {
            for &i in columns {
                needed[i] = true;
            }
        }
        let mut dependencies = Vec::new();
        for program in programs.iter().rev() {
            if program.is_virtual() && needed[program.col_index] {
                dependencies.clear();
                program.collect_dependencies(&mut dependencies);
                for &i in &dependencies {
                    needed[i] = true;
                }
            }
        }
        let selected: Vec<_> = programs
            .iter()
            .filter(|p| p.is_virtual() && needed[p.col_index])
            .collect();
        // Engines need only physical values. ALIAS slots retain NULL until evaluation.
        for program in programs.iter().filter(|p| p.is_virtual()) {
            needed[program.col_index] = false;
        }
        Self {
            columns: columns.map(|_| Cow::Owned((0..width).filter(|&i| needed[i]).collect())),
            programs: selected,
        }
    }

    /** Evaluate only the requested ALIAS closure, in dependency order. */
    pub fn compute(&self, row: &mut [Value], env: Env, rt: &mut Runtime) -> Result<()> {
        for prog in &self.programs {
            // Read the row (immutable) to evaluate, then write the result back — the two
            // borrows do not overlap. The `EvalCtx` reborrows `rt` each iteration (it is moved
            // into the context) and copies `env`.
            let value = {
                let mut ctx = EvalCtx {
                    rt: &mut *rt,
                    env,
                    outer: &[],
                };
                eval(&prog.expr, row, &mut ctx)?
            };
            row[prog.col_index] = value;
        }
        Ok(())
    }
}

/** Per-INSERT dependency state, reused for every row without per-row allocation. */
pub(crate) struct RowFills<'a> {
    fills: &'a [RowFill],
    dependencies: Vec<Vec<usize>>,
    needed: Vec<bool>,
}

impl<'a> RowFills<'a> {
    pub fn new(fills: &'a [RowFill], width: usize) -> Self {
        let dependencies = fills
            .iter()
            .map(|fill| {
                let mut columns = Vec::new();
                fill.collect_dependencies(&mut columns);
                columns
            })
            .collect();
        Self {
            fills,
            dependencies,
            needed: vec![false; width],
        }
    }

    /**
     * Compute stored values and constraint inputs. An ALIAS needed only by a DEFAULT
     * is skipped when that row already supplies the DEFAULT's destination.
     *
     * # Errors
     *
     * Expression evaluation errors keep their permanent codes.
     */
    pub fn compute(&mut self, row: &mut [Value], env: Env, rt: &mut Runtime) -> Result<()> {
        self.needed.fill(false);
        let active = |fill: &RowFill| !fill.if_null || row[fill.col_index].is_null();
        for fill in self.fills {
            if !fill.on_demand && active(fill) {
                self.needed[fill.col_index] = true;
            }
        }
        for (fill, dependencies) in self.fills.iter().zip(&self.dependencies).rev() {
            if self.needed[fill.col_index] && active(fill) {
                for &column in dependencies {
                    self.needed[column] = true;
                }
            }
        }
        for fill in self.fills {
            if !self.needed[fill.col_index] || (fill.if_null && !row[fill.col_index].is_null()) {
                continue;
            }
            let mut ctx = EvalCtx {
                rt: &mut *rt,
                env,
                outer: &[],
            };
            row[fill.col_index] = eval(&fill.expr, row, &mut ctx)?;
        }
        Ok(())
    }
}
