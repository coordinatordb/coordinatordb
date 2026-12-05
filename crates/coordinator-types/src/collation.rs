/*! Raw byte ordering used by native values. Locale ORDER BY uses explicit sort keys. */
use std::cmp::Ordering;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Collation {
    #[default]
    Binary,
}
/** Compare complete UTF-8 byte sequences without normalization. */
pub fn compare_text(left: &str, right: &str, _: Collation) -> Ordering {
    left.as_bytes().cmp(right.as_bytes())
}
/** Compare complete byte sequences, including embedded zero bytes. */
pub fn compare_bytes(left: &[u8], right: &[u8], _: Collation) -> Ordering {
    left.cmp(right)
}
