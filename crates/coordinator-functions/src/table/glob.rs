/*! Shared bounded brace-expansion and glob matching re-exported from `coordinator-fileformat`. */

pub(crate) use coordinator_fileformat::glob::{
    MAX_EXPANDED_PATHS, expand_braces_bounded, glob_match, has_glob_meta, literal_prefix,
};
