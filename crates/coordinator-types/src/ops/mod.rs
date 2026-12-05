/*!
 * Computation over values: the kernels of the operators, planned once from the argument
 * types, and [`Dispatch`], which applies the engine's default rules for the wrapper
 * types (`Nullable`, `LowCardinality`, `Variant`, `Dynamic`) around a kernel.
 *
 * - `dispatch` — [`Dispatch`] and its [`KernelSource`] seam.
 * - `arith` — the arithmetic and bitwise operators: [`ArithSource`] and [`UnarySource`].
 * - `compare` — the comparisons: [`CompareSource`].
 * - `logic` — `and`, `or`, `xor`, `not` ([`LogicSource`]) and the truth of a value ([`truth`]).
 * - `like` — the haystack of `like` and `notLike` ([`LikeSource`]).
 * - `temporal` — dates and times moved by numbers and intervals, and their differences.
 */

mod arith;
mod compare;
mod dispatch;
mod like;
mod logic;
mod temporal;

pub use arith::{ArithKernel, ArithSource, UnaryKernel, UnarySource};
pub use compare::{CompareCollation, CompareKernel, CompareSource};
pub use dispatch::{Dispatch, KernelSource};
pub use like::{LikeHaystack, LikeSource};
pub use logic::{LogicSource, and3, or3, truth, truth_value};
