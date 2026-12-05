use coordinator_types::Value;

/** One outer column's exact correlation-cache key (see the module docs). */
pub(crate) type CorrCell = Value;

/**
 * Build the correlation key for one outer row: the value of each register of `cols`, in
 * `cols` order (the caller passes `SubPlan::correlated_cols`, which is sorted + deduped).
 *
 * INVARIANT: every `c` in `cols` is `< row.len()` — it is an outer register `< outer_width`
 * and `row` is that outer row (width `outer_width`). The completeness of `correlated_cols`
 * (built at the binder's resolve site) is what makes this key sufficient: two outer rows
 * with equal values at exactly these registers drive the same deterministic result.
 *
 * Cost: one clone of each referenced value, so the key can outlive the outer row.
 *
 * # Panics
 *
 * Panics if some `c` in `cols` is `>= row.len()` (the invariant above). The caller
 * debug-asserts it first, so a planner bug surfaces there under test.
 */
pub(crate) fn corr_key(row: &[Value], cols: &[usize]) -> Vec<CorrCell> {
    cols.iter().map(|&c| row[c].clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_key_exactly_without_folding() {
        // Text is case- and space-exact, and every float keeps its bits.
        assert_ne!(
            corr_key(&[Value::string("abc")], &[0]),
            corr_key(&[Value::string("ABC")], &[0])
        );
        assert_ne!(
            corr_key(&[Value::string("ab")], &[0]),
            corr_key(&[Value::string("ab ")], &[0])
        );
        assert_ne!(
            corr_key(&[Value::Float64(f64::NAN)], &[0]),
            corr_key(&[Value::Float64(-f64::NAN)], &[0])
        );
        assert_eq!(
            corr_key(&[Value::Null], &[0]),
            corr_key(&[Value::Null], &[0]),
            "NULL == NULL for the cache"
        );
    }

    #[test]
    fn corr_key_selects_columns_in_order() {
        let row = [Value::Int64(10), Value::string("skip"), Value::Float64(2.0)];
        let key = corr_key(&row, &[0, 2]);
        assert_eq!(key, [Value::Int64(10), Value::Float64(2.0)]);
        let row2 = [
            Value::Int64(10),
            Value::string("other"),
            Value::Float64(2.0),
        ];
        assert_eq!(
            corr_key(&row2, &[0, 2]),
            key,
            "the unkeyed column does not affect the key"
        );
    }
}
