/*! Seeded Memory mutations and compaction checked against an independent row model. */
mod random_model;

#[test]
fn memory_changes_match_the_row_model() {
    for seed in 0..24 {
        random_model::changes(
            "MemoryStore",
            random_model::Kind::Integer,
            70_000 + seed,
            80,
        );
    }
}

#[test]
fn memory_persistent_reopen_loops_match_the_row_model() {
    for (index, &kind) in random_model::KINDS.iter().enumerate() {
        random_model::persistent_reopens(kind, 75_000 + index as u64 * 1_000, 42);
    }
}

#[test]
fn memory_queries_match_the_row_model() {
    for (index, &kind) in random_model::KINDS.iter().enumerate() {
        for seed in 0..4 {
            random_model::reads("MemoryStore", kind, 80_000 + index as u64 * 1_000 + seed);
        }
    }
}
