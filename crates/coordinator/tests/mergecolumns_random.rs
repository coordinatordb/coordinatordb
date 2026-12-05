/*! Seeded MergeColumns reads and mutations checked against an independent row model. */
mod random_model;

#[test]
fn merge_columns_queries_match_the_row_model() {
    for (index, kind) in random_model::KINDS.iter().enumerate() {
        for round in 0..4 {
            random_model::reads("MergeColumns", *kind, 1000 * index as u64 + round);
        }
    }
}

#[test]
fn merge_columns_mutations_match_the_row_model() {
    for (index, kind) in random_model::KINDS.iter().enumerate() {
        for round in 0..3 {
            random_model::changes(
                "MergeColumns",
                *kind,
                50_000 + 1000 * index as u64 + round,
                60,
            );
        }
    }
}
