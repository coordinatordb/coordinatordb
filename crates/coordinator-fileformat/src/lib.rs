/*! Reusable input formats, streaming decompression, archives, and binary value codecs. */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod archive;
pub mod binary_rows;
pub mod compression;
pub mod delimited;
pub mod format;
pub mod glob;
mod header;
pub mod input;
pub mod leb128;
pub mod messagepack;
pub mod npy;
pub mod options;
pub mod output;
pub mod protobuf;
pub mod regexp;
pub mod source;
#[cfg(test)]
mod testing;
pub mod type_codec;
pub mod value_codec;
pub mod xlsx;
