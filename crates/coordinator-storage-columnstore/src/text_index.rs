/*! Immutable full-text blocks with BM25 rescoring over all available snapshot blocks. */

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use coordinator_types::{Error, ErrorCode, Result, TextIndexDef, Value};
use tantivy::collector::DocSetCollector;
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, FileHandle, FileSlice, RamDirectory, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::query::QueryParser;
use tantivy::schema::{
    FAST, Field, INDEXED, IndexRecordOption, Schema, TextFieldIndexing, TextOptions,
};
use tantivy::{Index, IndexSettings, IndexWriter, Term, doc};

const MAGIC: &[u8; 4] = b"CTI\x01";
const ROW_FIELD: &str = "_coordinator_row";
const TEXT_FIELD: &str = "_coordinator_text";
const WRITER_MEMORY: usize = 32 << 20;

#[derive(Clone, Debug, Default)]
struct TrackedDirectory {
    inner: RamDirectory,
    paths: Arc<Mutex<BTreeSet<PathBuf>>>,
}

impl TrackedDirectory {
    fn paths(&self) -> Vec<PathBuf> {
        self.paths
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .iter()
            .cloned()
            .collect()
    }
}

impl Directory for TrackedDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        self.inner.get_file_handle(path)
    }

    fn open_read(&self, path: &Path) -> std::result::Result<FileSlice, OpenReadError> {
        self.inner.open_read(path)
    }

    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        self.paths
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(path);
        self.inner.delete(path)
    }

    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        self.inner.exists(path)
    }

    fn open_write(&self, path: &Path) -> std::result::Result<WritePtr, OpenWriteError> {
        let writer = self.inner.open_write(path)?;
        self.paths
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(path.to_owned());
        Ok(writer)
    }

    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> std::io::Result<()> {
        self.inner.atomic_write(path, data)?;
        self.paths
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(path.to_owned());
        Ok(())
    }

    fn sync_directory(&self) -> std::io::Result<()> {
        self.inner.sync_directory()
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
}

#[derive(Debug, Default)]
struct DocumentStats {
    length: u64,
    terms: BTreeMap<String, u32>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct CorpusStats {
    pub documents: u64,
    pub tokens: u64,
    pub frequencies: BTreeMap<String, u64>,
}

impl CorpusStats {
    pub fn average_length(&self) -> f64 {
        if self.documents == 0 {
            0.0
        } else {
            // Clamp total tokens to >= 1 so `document.length / average` stays finite even if `tokens == 0`.
            self.tokens.max(1) as f64 / self.documents as f64
        }
    }
}

pub(crate) struct TextBuilder {
    directory: TrackedDirectory,
    index: Index,
    writer: Option<IndexWriter>,
    row_field: Field,
    text_field: Field,
    documents: BTreeMap<u64, DocumentStats>,
    tokens: u64,
}

impl TextBuilder {
    pub fn new(def: TextIndexDef, data_type: &coordinator_types::DataType) -> Result<Self> {
        if *data_type != coordinator_types::DataType::String
            || def.k1 < 0.0
            || !(0.0..=1.0).contains(&def.b)
        {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "full_text requires a String column and valid BM25 parameters",
            ));
        }
        let mut schema = Schema::builder();
        let row_field = schema.add_u64_field(ROW_FIELD, INDEXED | FAST);
        let text_field = schema.add_text_field(
            TEXT_FIELD,
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_index_option(IndexRecordOption::WithFreqsAndPositions),
            ),
        );
        let directory = TrackedDirectory::default();
        let index = Index::create(directory.clone(), schema.build(), IndexSettings::default())
            .map_err(index_error)?;
        let writer = index
            .writer_with_num_threads(1, WRITER_MEMORY)
            .map_err(index_error)?;
        Ok(Self {
            directory,
            index,
            writer: Some(writer),
            row_field,
            text_field,
            documents: BTreeMap::new(),
            tokens: 0,
        })
    }

    pub fn push(&mut self, row: u64, value: &Value) -> Result<()> {
        let Value::String(bytes) = value else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "full_text requires String values",
            ));
        };
        let text = std::str::from_utf8(bytes).map_err(|_| {
            Error::new(
                ErrorCode::CannotParseText,
                "full_text requires valid UTF-8 document text",
            )
        })?;
        let analyzer = self
            .index
            .tokenizers()
            .get("default")
            .ok_or_else(|| Error::internal("full-text default analyzer is not registered"))?;
        let stats = analyze(analyzer, text)?;
        self.tokens = self
            .tokens
            .checked_add(stats.length)
            .ok_or_else(|| Error::internal("full-text token count overflow"))?;
        if self.documents.insert(row, stats).is_some() {
            return Err(Error::internal("duplicate row in full-text index block"));
        }
        self.writer
            .as_mut()
            .expect("full-text writer remains open until finish")
            .add_document(doc!(self.row_field => row, self.text_field => text))
            .map_err(index_error)?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<u8>> {
        self.writer
            .take()
            .expect("full-text writer remains open until finish")
            .commit()
            .map_err(index_error)?;
        let paths = self.directory.paths();
        let mut bytes = Vec::new();
        bytes.extend(MAGIC);
        put_u64(&mut bytes, self.tokens);
        put_u32(&mut bytes, paths.len())?;
        for path in paths {
            let path = path
                .to_str()
                .ok_or_else(|| Error::internal("non-UTF-8 full-text index filename"))?;
            let data = self
                .index
                .directory()
                .atomic_read(Path::new(path))
                .map_err(index_error)?;
            put_bytes(&mut bytes, path.as_bytes())?;
            put_u64(&mut bytes, data.len() as u64);
            bytes.extend(data);
        }
        put_u32(&mut bytes, self.documents.len())?;
        for (row, document) in self.documents {
            put_u64(&mut bytes, row);
            put_u64(&mut bytes, document.length);
            put_u32(&mut bytes, document.terms.len())?;
            for (term, frequency) in document.terms {
                put_bytes(&mut bytes, term.as_bytes())?;
                put_u32(&mut bytes, frequency as usize)?;
            }
        }
        Ok(bytes)
    }
}

struct LoadedDocument {
    row: u64,
    length: u64,
    terms: Box<[(u32, u32)]>,
}

impl LoadedDocument {
    #[inline]
    fn frequency(&self, term: u32) -> u32 {
        self.terms
            .binary_search_by_key(&term, |(id, _)| *id)
            .ok()
            .map(|position| self.terms[position].1)
            .unwrap_or(0)
    }
}

struct QueryTerm {
    id: Option<u32>,
    inverse: f64,
}

pub(crate) struct LoadedTextIndex {
    def: TextIndexDef,
    index: Index,
    text_field: Field,
    documents: Vec<LoadedDocument>,
    term_ids: HashMap<String, u32>,
    frequencies: Vec<u64>,
    tokens: u64,
    memory: usize,
    reader: std::sync::OnceLock<tantivy::IndexReader>,
}

impl LoadedTextIndex {
    pub fn load(def: TextIndexDef, bytes: &[u8]) -> Result<Self> {
        if bytes.get(..4) != Some(MAGIC) {
            return Err(Error::format("unknown full-text index format"));
        }
        let mut input = Input { bytes, at: 4 };
        let tokens = input.u64()?;
        let files = input.count()?;
        // Each file entry stores at least a 4-byte path length and an 8-byte data length.
        if files > input.remaining() / 12 {
            return Err(Error::format("full-text index file count exceeds payload"));
        }
        let directory = RamDirectory::create();
        let mut memory = 0;
        for _ in 0..files {
            let path = input.text()?.to_owned();
            if path.is_empty()
                || path == ".."
                || path.contains("../")
                || path.contains("/..")
                || path.starts_with('/')
                || path.contains('\\')
                || path.contains('\0')
            {
                return Err(Error::format("unsafe full-text index filename"));
            }
            let len = input.usize()?;
            let data = input.take(len)?;
            memory += path.len() + data.len();
            directory
                .atomic_write(Path::new(&path), data)
                .map_err(format_error)?;
        }
        let documents_count = input.count()?;
        // Each document entry stores at least row (8B) + length (8B) + term count (4B).
        if documents_count > input.remaining() / 20 {
            return Err(Error::format(
                "full-text index document count exceeds payload",
            ));
        }
        let mut documents = Vec::with_capacity(documents_count);
        let mut term_ids = HashMap::new();
        for _ in 0..documents_count {
            let row = input.u64()?;
            let length = input.u64()?;
            let terms_count = input.count()?;
            // Each term entry stores at least a 4-byte string length and a 4-byte frequency.
            if terms_count > input.remaining() / 8 {
                return Err(Error::format("full-text index term count exceeds payload"));
            }
            let mut terms = Vec::with_capacity(terms_count);
            for _ in 0..terms_count {
                let term = input.text()?.to_owned();
                let frequency = input.u32()?;
                if frequency == 0 {
                    return Err(Error::format("invalid full-text term statistics"));
                }
                let next = u32::try_from(term_ids.len())
                    .map_err(|_| Error::format("too many full-text terms"))?;
                let id = *term_ids.entry(term).or_insert(next);
                terms.push((id, frequency));
            }
            terms.sort_unstable_by_key(|(id, _)| *id);
            if terms.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(Error::format("invalid full-text term statistics"));
            }
            if documents
                .last()
                .is_some_and(|document: &LoadedDocument| document.row >= row)
            {
                return Err(Error::format(
                    "duplicate or unordered full-text document row",
                ));
            }
            documents.push(LoadedDocument {
                row,
                length,
                terms: terms.into_boxed_slice(),
            });
        }
        if input.at != bytes.len() {
            return Err(Error::format("trailing full-text index payload"));
        }
        let mut frequencies = vec![0; term_ids.len()];
        for document in &documents {
            for &(id, _) in document.terms.iter() {
                frequencies[id as usize] += 1;
            }
        }
        let index = Index::open(directory).map_err(format_error)?;
        let schema = index.schema();
        schema.get_field(ROW_FIELD).map_err(format_error)?;
        let text_field = schema.get_field(TEXT_FIELD).map_err(format_error)?;
        Ok(Self {
            def,
            index,
            text_field,
            documents,
            term_ids,
            frequencies,
            tokens,
            memory,
            reader: std::sync::OnceLock::new(),
        })
    }

    pub fn memory_usage(&self) -> usize {
        self.memory
            + std::mem::size_of_val(self.documents.as_slice())
            + self
                .documents
                .iter()
                .map(|document| std::mem::size_of_val(document.terms.as_ref()))
                .sum::<usize>()
            + self.term_ids.capacity() * std::mem::size_of::<(std::ptr::NonNull<String>, u32)>()
            + self
                .term_ids
                .keys()
                .map(|term| std::mem::size_of::<String>() + term.capacity())
                .sum::<usize>()
            + std::mem::size_of_val(self.frequencies.as_slice())
    }

    pub fn add_stats(&self, terms: &[String], stats: &mut CorpusStats) {
        stats.documents += self.documents.len() as u64;
        stats.tokens += self.tokens;
        for term in terms {
            let frequency = self
                .term_ids
                .get(term)
                .map(|id| self.frequencies[*id as usize])
                .unwrap_or(0);
            *stats.frequencies.entry(term.clone()).or_default() += frequency;
        }
    }

    pub fn terms(&self, query: &str) -> Result<Vec<String>> {
        let parsed = self.parse(query)?;
        let mut terms = BTreeSet::new();
        parsed.query_terms(&mut |term: &Term, _| {
            if term.field() == self.text_field
                && let Some(text) = term.value().as_str()
            {
                terms.insert(text.to_owned());
            }
        });
        Ok(terms.into_iter().collect())
    }

    #[inline]
    fn document(&self, row: u64) -> Option<&LoadedDocument> {
        let first = self.documents.first()?.row;
        if let Some(position) = row
            .checked_sub(first)
            .and_then(|row| usize::try_from(row).ok())
            && let Some(document) = self.documents.get(position)
            && document.row == row
        {
            return Some(document);
        }
        self.documents
            .binary_search_by_key(&row, |document| document.row)
            .ok()
            .map(|position| &self.documents[position])
    }

    pub fn search(&self, query: &str, stats: &CorpusStats) -> Result<Vec<(u64, f64)>> {
        if stats.documents == 0 {
            return Ok(Vec::new());
        }
        let parsed = self.parse(query)?;
        let mut terms = BTreeSet::new();
        parsed.query_terms(&mut |term: &Term, _| {
            if term.field() == self.text_field
                && let Some(text) = term.value().as_str()
            {
                terms.insert(text.to_owned());
            }
        });
        let terms: Vec<_> = terms
            .into_iter()
            .map(|term| {
                let documents = stats
                    .frequencies
                    .get(&term)
                    .copied()
                    .unwrap_or(0)
                    .min(stats.documents) as f64;
                let inverse =
                    (1.0 + (stats.documents as f64 - documents + 0.5) / (documents + 0.5)).ln();
                QueryTerm {
                    id: self.term_ids.get(&term).copied(),
                    inverse,
                }
            })
            .collect();
        if self.reader.get().is_none() {
            let reader = self.index.reader().map_err(index_error)?;
            let _ = self.reader.set(reader);
        }
        let searcher = self
            .reader
            .get()
            .expect("full-text reader was initialized")
            .searcher();
        let addresses = searcher
            .search(&parsed, &DocSetCollector)
            .map_err(index_error)?;
        let columns = searcher
            .segment_readers()
            .iter()
            .map(|segment| segment.fast_fields().u64(ROW_FIELD))
            .collect::<tantivy::Result<Vec<_>>>()
            .map_err(index_error)?;
        let mut matches = Vec::with_capacity(addresses.len());
        for address in addresses {
            let row = columns
                .get(address.segment_ord as usize)
                .and_then(|column| column.first(address.doc_id))
                .ok_or_else(|| Error::format("full-text match has no row address"))?;
            let document = self
                .document(row)
                .ok_or_else(|| Error::format("full-text match has no document statistics"))?;
            matches.push((row, score(document, &terms, self.def, stats)));
        }
        matches.sort_unstable_by_key(|(row, _)| *row);
        Ok(matches)
    }

    fn parse(&self, query: &str) -> Result<Box<dyn tantivy::query::Query>> {
        QueryParser::for_index(&self.index, vec![self.text_field])
            .parse_query(query)
            .map_err(|error| {
                Error::new(
                    ErrorCode::CannotParseText,
                    format!("cannot parse full-text query: {error}"),
                )
            })
    }
}

/**
 * Parse `query` using the default full-text analyzer and return its sorted unique terms
 * alongside a matching analyzer handle for exact fallback BM25 corpus statistics.
 *
 * # Errors
 *
 * Returns `CANNOT_PARSE_TEXT` for an invalid query or `INTERNAL_ERROR` if the default
 * analyzer cannot be initialized.
 */
pub(crate) fn prepare_exact_stats(
    query: &str,
) -> Result<(Vec<String>, tantivy::tokenizer::TextAnalyzer)> {
    let mut schema = Schema::builder();
    let text_field = schema.add_text_field(
        TEXT_FIELD,
        TextOptions::default().set_indexing_options(
            TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqsAndPositions),
        ),
    );
    let index = Index::create(
        RamDirectory::create(),
        schema.build(),
        IndexSettings::default(),
    )
    .map_err(index_error)?;
    let parsed = QueryParser::for_index(&index, vec![text_field])
        .parse_query(query)
        .map_err(|error| {
            Error::new(
                ErrorCode::CannotParseText,
                format!("cannot parse full-text query: {error}"),
            )
        })?;
    let mut terms = BTreeSet::new();
    parsed.query_terms(&mut |term: &Term, _| {
        if term.field() == text_field
            && let Some(text) = term.value().as_str()
        {
            terms.insert(text.to_owned());
        }
    });
    let analyzer = index
        .tokenizers()
        .get("default")
        .ok_or_else(|| Error::internal("full-text default analyzer is not registered"))?;
    Ok((terms.into_iter().collect(), analyzer))
}

/**
 * Accumulate exact document-level BM25 corpus statistics for one unindexed `String` value
 * without constructing an inverted index writer.
 *
 * `query_terms` must be sorted in ascending lexicographical order (as returned by
 * [`prepare_exact_stats`] or [`LoadedTextIndex::terms`]).
 *
 * # Errors
 *
 * Returns `ILLEGAL_TYPE_OF_ARGUMENT` for non-string values or `CANNOT_PARSE_TEXT` for
 * invalid UTF-8 document text.
 */
pub(crate) fn add_exact_document_stats(
    analyzer: &mut tantivy::tokenizer::TextAnalyzer,
    value: &Value,
    query_terms: &[String],
    stats: &mut CorpusStats,
) -> Result<()> {
    let Value::String(bytes) = value else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "full_text requires String values",
        ));
    };
    let text = std::str::from_utf8(bytes).map_err(|_| {
        Error::new(
            ErrorCode::CannotParseText,
            "full_text requires valid UTF-8 document text",
        )
    })?;
    let mut length = 0u64;
    let mut matched = vec![false; query_terms.len()];
    let mut stream = analyzer.token_stream(text);
    while stream.advance() {
        length = length
            .checked_add(1)
            .ok_or_else(|| Error::internal("document token count overflow"))?;
        let tok = stream.token().text.as_str();
        if let Ok(idx) = query_terms.binary_search_by(|t| t.as_str().cmp(tok)) {
            matched[idx] = true;
        }
    }
    stats.documents += 1;
    stats.tokens = stats.tokens.saturating_add(length);
    for (term, hit) in query_terms.iter().zip(matched) {
        if hit {
            *stats.frequencies.entry(term.clone()).or_default() += 1;
        }
    }
    Ok(())
}

fn analyze(mut analyzer: tantivy::tokenizer::TextAnalyzer, text: &str) -> Result<DocumentStats> {
    let mut terms = BTreeMap::new();
    let mut length = 0u64;
    let mut stream = analyzer.token_stream(text);
    while stream.advance() {
        length = length
            .checked_add(1)
            .ok_or_else(|| Error::internal("document token count overflow"))?;
        *terms.entry(stream.token().text.clone()).or_insert(0) += 1;
    }
    Ok(DocumentStats { length, terms })
}

fn score(
    document: &LoadedDocument,
    terms: &[QueryTerm],
    def: TextIndexDef,
    stats: &CorpusStats,
) -> f64 {
    if stats.documents == 0 {
        return 0.0;
    }
    let average = stats.average_length();
    let length_normalizer = 1.0 - def.b + def.b * document.length as f64 / average;
    terms
        .iter()
        .map(|term| {
            let Some(id) = term.id else { return 0.0 };
            let frequency = document.frequency(id) as f64;
            if frequency == 0.0 {
                return 0.0;
            }
            term.inverse * frequency * (def.k1 + 1.0) / (frequency + def.k1 * length_normalizer)
        })
        .sum()
}

struct Input<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Input<'_> {
    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.at)
    }

    fn take(&mut self, len: usize) -> Result<&[u8]> {
        let end = self
            .at
            .checked_add(len)
            .ok_or_else(|| Error::format("full-text payload overflow"))?;
        let data = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| Error::format("truncated full-text payload"))?;
        self.at = end;
        Ok(data)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("four bytes"),
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn usize(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?)
            .map_err(|_| Error::format("full-text payload exceeds the address space"))
    }

    fn count(&mut self) -> Result<usize> {
        usize::try_from(self.u32()?)
            .map_err(|_| Error::format("full-text item count exceeds the address space"))
    }

    fn text(&mut self) -> Result<&str> {
        let len = self.u32()? as usize;
        std::str::from_utf8(self.take(len)?)
            .map_err(|_| Error::format("full-text index contains invalid UTF-8"))
    }
}

fn put_u32(output: &mut Vec<u8>, value: usize) -> Result<()> {
    let value = u32::try_from(value)
        .map_err(|_| Error::internal("full-text index item count exceeds UInt32"))?;
    output.extend(value.to_le_bytes());
    Ok(())
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend(value.to_le_bytes());
}

fn put_bytes(output: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    put_u32(output, bytes.len())?;
    output.extend(bytes);
    Ok(())
}

fn index_error(error: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::InternalError,
        format!("full-text index error: {error}"),
    )
}

fn format_error(error: impl std::fmt::Display) -> Error {
    Error::format(format!("invalid full-text index: {error}"))
}
