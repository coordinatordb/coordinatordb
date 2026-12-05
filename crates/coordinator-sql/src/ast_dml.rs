/*! INSERT and lightweight row changes. */
use crate::{Expr, QualifiedName, Select, Setting, With};

/** Append rows from VALUES or a SELECT result. */
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    pub with: Option<With>,
    pub table: QualifiedName,
    pub columns: Option<Vec<String>>,
    pub source: InsertSource,
}

/** Source rows, preserving their expression types. */
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    Values(Vec<Vec<Expr>>),
    Select(Box<Select>),
    /** A SELECT whose trailing FORMAT supplies rows to its `input(...)` source. */
    SelectWithFormat(Box<Select>, String),
    /** A format name parsed by the client; execution receives the payload separately. */
    Format(String),
}

/** Change selected rows through sparse patches, leaving the original column files in place. */
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    pub with: Option<With>,
    pub table: QualifiedName,
    pub assignments: Vec<(String, Expr)>,
    pub selection: Expr,
    pub settings: Vec<Setting>,
}

/** Remove selected rows through the table's lightweight mutation support. */
#[derive(Debug, Clone, PartialEq)]
pub struct Delete {
    pub with: Option<With>,
    pub table: QualifiedName,
    pub alias: Option<String>,
    pub where_clause: Option<Expr>,
    pub settings: Vec<Setting>,
}
