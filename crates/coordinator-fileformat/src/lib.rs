/*! Reusable input formats, streaming decompression, and binary value codecs. */
pub mod binary_rows;
pub mod compression;
pub mod delimited;
pub mod format;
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
