/*!
 * The binder: name resolution ([`scope`]) and expression lowering ([`expr`], with the
 * operators in [`operators`] and the dotted names in [`subcolumn`]) that turn the SQL
 * AST into compiled `coordinator_expr::EvalExpr`, each with its static type
 * ([`typed`]), and with the calls of constants folded to their values ([`fold`]); the
 * collation rules ([`collation`]); and the column type inference built on them
 * ([`column_type`]).
 * This file only re-exports the parts.
 */

pub mod column_type;
pub mod expr;
pub(crate) mod fold;
pub(crate) mod higher_order;
pub(crate) mod operators;
pub mod scope;
pub(crate) mod subcolumn;
pub mod typed;
pub(crate) mod user_function;

pub use column_type::ColumnTypeBinder;
pub(crate) use expr::function_is_aggregate_in_catalog;
pub(crate) use expr::{bind_condition, builds_tuple, ordinal_literal, term_sort_key};
pub use expr::{bind_expr, bind_typed, function_is_aggregate};
pub use scope::{Coalesced, Grouping, ResolvedColumn, Scope, Source, Windowing};
pub use typed::Bound;
pub use user_function::{
    called_user_function_names, find_dependent_user_functions, select_called_function_names,
    validate_user_function, validate_user_function_with_access,
};
