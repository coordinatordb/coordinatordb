/*! Reusable streaming compression resolution for local and external byte sources. */

use std::io::{BufReader, Read, Write};

use coordinator_types::{Error, ErrorCode, Result};

/** Compression selected explicitly or resolved from a source path suffix. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Compression {
    #[default]
    Auto,
    None,
    Gzip,
    Zstd,
}

impl Compression {
    /** Parse the table-function compression argument. */
    pub fn resolve(name: &str) -> Result<Self> {
        if name.eq_ignore_ascii_case("auto") || name.is_empty() {
            Ok(Self::Auto)
        } else if name.eq_ignore_ascii_case("none") {
            Ok(Self::None)
        } else if name.eq_ignore_ascii_case("gz") || name.eq_ignore_ascii_case("gzip") {
            Ok(Self::Gzip)
        } else if name.eq_ignore_ascii_case("zst") || name.eq_ignore_ascii_case("zstd") {
            Ok(Self::Zstd)
        } else {
            Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("Unsupported file compression {name}"),
            ))
        }
    }

    /** Resolve automatic compression without inspecting or buffering the source bytes. */
    pub fn for_path(self, path: &str) -> Self {
        if self != Self::Auto {
            return self;
        }
        match suffix(path).as_str() {
            "gz" | "gzip" => Self::Gzip,
            "zst" | "zstd" => Self::Zstd,
            _ => Self::None,
        }
    }

    /** Wrap an open source in its plain streaming reader. */
    pub fn reader<R: Read>(self, reader: R, path: &str) -> Result<CompressionReader<R>> {
        Ok(match self.for_path(path) {
            Self::None => CompressionReader::Plain(reader),
            Self::Gzip => CompressionReader::Gzip(flate2::read::MultiGzDecoder::new(reader)),
            Self::Zstd => CompressionReader::Zstd(zstd::stream::read::Decoder::new(reader)?),
            Self::Auto => unreachable!("automatic compression was resolved from the path"),
        })
    }

    /** Wrap an output sink in a streaming compressor resolved from `self` and `path`. */
    pub fn writer<W: Write>(self, writer: W, path: &str) -> Result<CompressionWriter<W>> {
        Ok(match self.for_path(path) {
            Self::None => CompressionWriter::Plain(writer),
            Self::Gzip => CompressionWriter::Gzip(flate2::write::GzEncoder::new(
                writer,
                flate2::Compression::default(),
            )),
            Self::Zstd => CompressionWriter::Zstd(zstd::stream::write::Encoder::new(writer, 1)?),
            Self::Auto => unreachable!("automatic compression was resolved from the path"),
        })
    }
}

/** A streaming output writer with explicit trailer finalization for compressed formats. */
pub enum CompressionWriter<W: Write> {
    Plain(W),
    Gzip(flate2::write::GzEncoder<W>),
    Zstd(zstd::stream::write::Encoder<'static, W>),
}

impl<W: Write> CompressionWriter<W> {
    /**
     * Flush buffered data, write any compression trailer, and return the underlying sink.
     *
     * # Errors
     *
     * Returns `IO_ERROR` (or preserves an embedded `Error`) if flushing or finalization fails.
     */
    pub fn finish(self) -> std::io::Result<W> {
        match self {
            Self::Plain(mut writer) => {
                writer.flush()?;
                Ok(writer)
            }
            Self::Gzip(encoder) => encoder.finish(),
            Self::Zstd(encoder) => encoder.finish(),
        }
    }
}

impl<W: Write> Write for CompressionWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(writer) => writer.write(buf),
            Self::Gzip(encoder) => encoder.write(buf),
            Self::Zstd(encoder) => encoder.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(writer) => writer.flush(),
            Self::Gzip(encoder) => encoder.flush(),
            Self::Zstd(encoder) => encoder.flush(),
        }
    }
}

/** A plain byte stream; compressed read failures retain `CANNOT_DECOMPRESS`. */
#[allow(clippy::large_enum_variant)]
pub enum CompressionReader<R: Read> {
    Plain(R),
    Gzip(flate2::read::MultiGzDecoder<R>),
    Zstd(zstd::stream::read::Decoder<'static, BufReader<R>>),
}

impl<R: Read> Read for CompressionReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(reader) => reader.read(buffer),
            Self::Gzip(reader) => reader.read(buffer).map_err(decompression_failure),
            Self::Zstd(reader) => reader.read(buffer).map_err(decompression_failure),
        }
    }
}

fn decompression_failure(error: std::io::Error) -> std::io::Error {
    if error.get_ref().is_some_and(|inner| inner.is::<Error>()) {
        return error;
    }
    std::io::Error::other(Error::new(
        ErrorCode::CannotDecompress,
        format!("Cannot decompress input stream: {error}"),
    ))
}

fn suffix(path: &str) -> String {
    path.rsplit('/')
        .next()
        .unwrap_or(path)
        .rsplit_once('.')
        .map(|(_, suffix)| suffix.to_ascii_lowercase())
        .unwrap_or_default()
}

/** Remove one recognized compression suffix before format inference. */
pub(crate) fn without_compression_suffix(path: &str) -> &str {
    let suffix = suffix(path);
    if matches!(suffix.as_str(), "gz" | "gzip" | "zst" | "zstd") {
        &path[..path.len() - suffix.len() - 1]
    } else {
        path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn resolves_compound_suffixes_without_reading_ahead() {
        assert_eq!(
            Compression::Auto.for_path("events.csv.gz"),
            Compression::Gzip
        );
        assert_eq!(
            Compression::Auto.for_path("events.csv.zst"),
            Compression::Zstd
        );
        assert_eq!(without_compression_suffix("events.csv.gz"), "events.csv");
        assert_eq!(without_compression_suffix("events.csv"), "events.csv");
    }

    #[test]
    fn gzip_and_zstd_accept_arbitrary_source_chunks() {
        let plain = b"first\nsecond\n";
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(plain).unwrap();
        let gzip = gzip.finish().unwrap();
        let zstd = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        for (compression, bytes) in [(Compression::Gzip, gzip), (Compression::Zstd, zstd)] {
            for split in 0..=bytes.len() {
                let chunks = OneByteReader::new([&bytes[..split], &bytes[split..]].concat());
                let mut reader = compression.reader(chunks, "input").unwrap();
                let mut decoded = Vec::new();
                reader.read_to_end(&mut decoded).unwrap();
                assert_eq!(decoded, plain);
            }
        }
    }

    #[test]
    fn damaged_streams_fail_during_full_execution() {
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(b"some payload").unwrap();
        let gzip = gzip.finish().unwrap();
        for bytes in [
            gzip[..gzip.len() - 3].to_vec(),
            [gzip, b"garbage".to_vec()].concat(),
        ] {
            let mut reader = Compression::Gzip
                .reader(Cursor::new(bytes), "input")
                .unwrap();
            let error = reader.read_to_end(&mut Vec::new()).unwrap_err();
            let inner = error.into_inner().unwrap().downcast::<Error>().unwrap();
            assert_eq!(inner.error_code(), ErrorCode::CannotDecompress);
        }
    }

    #[test]
    fn zstd_rejects_trailing_garbage_and_valid_empty_streams_finish() {
        let encoded = zstd::stream::encode_all(b"payload".as_slice(), 1).unwrap();
        let mut reader = Compression::Zstd
            .reader(
                Cursor::new([encoded, b"garbage".to_vec()].concat()),
                "input",
            )
            .unwrap();
        assert!(reader.read_to_end(&mut Vec::new()).is_err());

        for (compression, encoded) in [
            (Compression::Gzip, {
                let mut encoder =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(b"").unwrap();
                encoder.finish().unwrap()
            }),
            (
                Compression::Zstd,
                zstd::stream::encode_all(b"".as_slice(), 1).unwrap(),
            ),
        ] {
            let mut reader = compression.reader(Cursor::new(encoded), "input").unwrap();
            assert_eq!(reader.read_to_end(&mut Vec::new()).unwrap(), 0);
        }
    }

    struct OneByteReader(Cursor<Vec<u8>>);
    impl OneByteReader {
        fn new(bytes: Vec<u8>) -> Self {
            Self(Cursor::new(bytes))
        }
    }
    impl Read for OneByteReader {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            let length = buffer.len().min(1);
            self.0.read(&mut buffer[..length])
        }
    }
}
