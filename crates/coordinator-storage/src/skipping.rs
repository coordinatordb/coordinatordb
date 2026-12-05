/*! Compiled index expressions and conservative block predicates shared with storage engines. */

use std::sync::{Arc, OnceLock};

use coordinator_catalog::{SkippingIndex, TableDef};
use coordinator_types::{ComparisonOp, Error, Result, Value};

use crate::RowExpr;

/** A persisted definition together with its evaluator over a logical table row. */
#[derive(Clone)]
pub struct SkipProgram {
    pub index: SkippingIndex,
    pub expression: Arc<dyn RowExpr>,
}

/** Binds expressions using the same registry that plans queries on the database. */
pub trait SkipCompiler: Send + Sync {
    fn compile(&self, table: &TableDef) -> Result<Vec<SkipProgram>>;
}

/** Database-wide compiler available to foreground writes and background merges. */
#[derive(Default)]
pub struct SkipCompilerSlot(OnceLock<Arc<dyn SkipCompiler>>);

impl SkipCompilerSlot {
    pub fn set(&self, compiler: Arc<dyn SkipCompiler>) {
        self.0.get_or_init(|| compiler);
    }

    /** Compile the table's current index definitions before producing a part. */
    pub fn compile(&self, table: &TableDef) -> Result<Vec<SkipProgram>> {
        if table.skipping_indexes().is_empty() {
            return Ok(Vec::new());
        }
        self.0
            .get()
            .ok_or_else(|| Error::internal("Missing data skipping index compiler"))?
            .compile(table)
    }
}

/** A necessary condition for keeping a granule. Each side of a union is a conjunction. */
#[derive(Debug, Clone, PartialEq)]
pub enum IndexFilter {
    Probe {
        id: u128,
        predicate: SkipPredicate,
    },
    /** Literal bounds over the primary key or an address projection. */
    Ordered {
        projection: Option<u128>,
        ranges: Vec<LiteralKeyRange>,
    },
    Union {
        left: Vec<Self>,
        right: Vec<Self>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiteralKeyRange {
    pub low: Option<(Vec<Value>, bool)>,
    pub high: Option<(Vec<Value>, bool)>,
}

impl LiteralKeyRange {
    pub fn borrowed(&self) -> crate::KeyRange<'_> {
        fn prefix(end: &(Vec<Value>, bool)) -> crate::KeyPrefix<'_> {
            crate::KeyPrefix {
                values: &end.0,
                inclusive: end.1,
            }
        }
        crate::KeyRange {
            low: self.low.as_ref().map(prefix),
            high: self.high.as_ref().map(prefix),
        }
    }
}

impl IndexFilter {
    /** The index names and boolean grouping used by EXPLAIN for this pruning step. */
    pub fn description(&self, table: &TableDef) -> Option<String> {
        match self {
            Self::Probe { id, .. } => table
                .skipping_indexes()
                .iter()
                .find(|index| index.id == *id)
                .map(|index| index.name.clone()),
            Self::Ordered {
                projection: None, ..
            } => Some("primary key".into()),
            Self::Ordered {
                projection: Some(id),
                ..
            } => table
                .projections()
                .iter()
                .find(|projection| projection.id == *id)
                .map(|projection| projection.name.clone()),
            Self::Union { left, right } => {
                let names = |items: &[Self]| -> Option<String> {
                    Some(
                        items
                            .iter()
                            .map(|item| item.description(table))
                            .collect::<Option<Vec<_>>>()?
                            .join(" AND "),
                    )
                };
                Some(format!("({} OR {})", names(left)?, names(right)?))
            }
        }
    }
}

/** Probe values use the indexed type. A component selects one field of a tuple. */
#[derive(Debug, Clone, PartialEq)]
pub enum SkipPredicate {
    Compare {
        component: Option<usize>,
        op: ComparisonOp,
        value: Value,
    },
    In {
        component: Option<usize>,
        values: Vec<Value>,
    },
    HasAny(Vec<Value>),
    HasAll(Vec<Value>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}
