/*! Function names, case rules, and documentation generated from the project catalog. */

use std::borrow::Cow;

use crate::documentation::{EMPTY_DOCUMENTATION, FunctionDocumentation};

mod a_c;
mod d_k;
mod l_r;
mod s;
mod t_z;

/** The namespace of a public function name. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    Scalar,
    Aggregate,
    Window,
    Table,
    SpecialForm,
}

/** One public function name and its introspection metadata. */
#[derive(Debug, Clone, Copy)]
pub struct FunctionName {
    pub name: &'static str,
    pub kind: FunctionKind,
    pub case_insensitive: bool,
    pub alias_to: &'static str,
    pub documentation: &'static FunctionDocumentation,
    pub allow_readonly: bool,
}

const TOTAL_FUNCTION_NAMES: usize = a_c::ENTRIES.len()
    + d_k::ENTRIES.len()
    + l_r::ENTRIES.len()
    + s::ENTRIES.len()
    + t_z::ENTRIES.len();

/** Concatenate alphabetical catalog chunks into one contiguous slice at compile time. */
const fn concat_function_names<const N: usize>(chunks: &[&[FunctionName]]) -> [FunctionName; N] {
    let mut out = [FunctionName {
        name: "",
        kind: FunctionKind::Scalar,
        case_insensitive: false,
        alias_to: "",
        documentation: &EMPTY_DOCUMENTATION,
        allow_readonly: false,
    }; N];
    let mut offset = 0;
    let mut chunk_idx = 0;
    while chunk_idx < chunks.len() {
        let chunk = chunks[chunk_idx];
        let mut i = 0;
        while i < chunk.len() {
            out[offset] = chunk[i];
            offset += 1;
            i += 1;
        }
        chunk_idx += 1;
    }
    assert!(offset == N, "function name count mismatch");
    out
}

static FUNCTION_NAME_ARRAY: [FunctionName; TOTAL_FUNCTION_NAMES] = concat_function_names(&[
    a_c::ENTRIES,
    d_k::ENTRIES,
    l_r::ENTRIES,
    s::ENTRIES,
    t_z::ENTRIES,
]);

/** The supported names' reference metadata; lookup is logarithmic without allocation. */
pub const FUNCTION_NAMES: &[FunctionName] = &FUNCTION_NAME_ARRAY;

fn entry(name: &str) -> Option<&'static FunctionName> {
    let index = FUNCTION_NAMES
        .binary_search_by(|entry| {
            entry
                .name
                .bytes()
                .map(|b| b.to_ascii_lowercase())
                .cmp(name.bytes().map(|b| b.to_ascii_lowercase()))
        })
        .ok()?;
    let entry = &FUNCTION_NAMES[index];
    (entry.case_insensitive || entry.name == name).then_some(entry)
}
/** Canonical spelling when name obeys the function's own case rule, else None. */
pub fn canonical_function_name(name: &str) -> Option<&'static str> {
    entry(name).map(|entry| entry.name)
}
/** Registry key with case folding only for names whose contract permits it. */
pub(crate) fn function_key(name: &str) -> Cow<'_, str> {
    match entry(name) {
        Some(entry) if entry.case_insensitive => Cow::Owned(entry.name.to_ascii_lowercase()),
        Some(entry) => Cow::Borrowed(entry.name),
        None => Cow::Borrowed(name),
    }
}

#[cfg(test)]
mod tests;
