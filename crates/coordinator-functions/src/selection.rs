use coordinator_columns::RowSelection;

/** Invoke `visit` with source row ids, keeping `All` and `Range` free of indirection. */
pub(crate) fn for_each_selected(
    rows: usize,
    selection: &RowSelection,
    mut visit: impl FnMut(usize),
) {
    match selection {
        RowSelection::All => {
            for row in 0..rows {
                visit(row);
            }
        }
        RowSelection::Range { start, end } => {
            for row in *start..*end {
                visit(row as usize);
            }
        }
        RowSelection::Indices(indices) => {
            for &row in indices.iter() {
                visit(row as usize);
            }
        }
    }
}
