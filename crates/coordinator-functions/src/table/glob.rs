/*! Shared bounded brace-expansion and glob matching for local files and object storage keys. */

use coordinator_types::{Error, ErrorCode, Result};

/** Maximum number of expanded paths or listed objects accepted by one table-function call. */
pub(crate) const MAX_EXPANDED_PATHS: usize = 100_000;
const MAX_BRACE_DEPTH: usize = 32;

/** Whether `pattern` contains any glob wildcard or brace syntax (`*`, `?`, `{`). */
pub(crate) fn has_glob_meta(pattern: &str) -> bool {
    pattern
        .bytes()
        .any(|byte| matches!(byte, b'*' | b'?' | b'{'))
}

/// Longest directory-aligned literal prefix before the first glob metacharacter (`*`, `?`, `{`).
///
/// Used by object storage listings so `events/2026/*.parquet` lists only under `events/2026/`.
pub(crate) fn literal_prefix(pattern: &str) -> &str {
    let first_meta = pattern
        .bytes()
        .position(|byte| matches!(byte, b'*' | b'?' | b'{'))
        .unwrap_or(pattern.len());
    let head = &pattern[..first_meta];
    if first_meta == pattern.len() {
        head
    } else if let Some(slash) = head.rfind('/') {
        &head[..=slash]
    } else {
        ""
    }
}

/**
 * Expand brace alternatives (`{a,b}` and numeric ranges `{1..10}`) with strict depth and
 * cardinality bounds.
 *
 * # Errors
 *
 * * `INVALID_ARGUMENT` - unclosed brace or malformed numeric range.
 * * `SQL_LIMIT_EXCEEDED` - nesting exceeds `MAX_BRACE_DEPTH` or expansion exceeds `remaining`.
 */
pub(crate) fn expand_braces_bounded(
    pattern: &str,
    depth: usize,
    remaining: &mut usize,
    out: &mut Vec<String>,
) -> Result<()> {
    let Some(open) = pattern.find('{') else {
        if *remaining == 0 {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!(
                    "File glob brace expansion exceeds the limit of {MAX_EXPANDED_PATHS} paths"
                ),
            ));
        }
        *remaining -= 1;
        out.push(pattern.to_owned());
        return Ok(());
    };
    if depth >= MAX_BRACE_DEPTH {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!("File glob brace nesting exceeds the limit of {MAX_BRACE_DEPTH}"),
        ));
    }
    let Some(close_relative) = pattern[open + 1..].find('}') else {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Unclosed file glob brace",
        ));
    };
    let close = open + 1 + close_relative;
    let body = &pattern[open + 1..close];
    let alternatives: Vec<String> = if let Some((start, end)) = body.split_once("..") {
        let start_val: u64 = start
            .parse()
            .map_err(|_| Error::new(ErrorCode::InvalidArgument, "Invalid file glob range"))?;
        let end_val: u64 = end
            .parse()
            .map_err(|_| Error::new(ErrorCode::InvalidArgument, "Invalid file glob range"))?;
        if end_val < start_val || end_val - start_val > MAX_EXPANDED_PATHS as u64 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Invalid file glob range",
            ));
        }
        // Preserve zero-padding when written like `{01..12}`.
        let pad_width = if start.len() > 1 && start.starts_with('0') {
            start.len()
        } else {
            0
        };
        (start_val..=end_val)
            .map(|value| {
                if pad_width > 0 {
                    format!("{value:0pad_width$}")
                } else {
                    value.to_string()
                }
            })
            .collect()
    } else {
        body.split(',').map(str::to_owned).collect()
    };
    if alternatives.len() > *remaining {
        return Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            format!("File glob brace expansion exceeds the limit of {MAX_EXPANDED_PATHS} paths"),
        ));
    }
    for alternative in alternatives {
        let replaced = format!(
            "{}{}{}",
            &pattern[..open],
            alternative,
            &pattern[close + 1..]
        );
        expand_braces_bounded(&replaced, depth + 1, remaining, out)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum GlobToken {
    Literal(u8),
    AnyNonSlash,
    StarNonSlash,
    DoubleStar,
    DoubleStarSlash,
}

/// Match a normalized forward-slash relative path against a glob pattern using linear-memory DP.
///
/// Single `*` and `?` stay within one path segment (never crossing `/`), `**` spans across `/`,
/// and a segment-leading double-star directory wildcard matches zero or more directory levels.
pub(crate) fn glob_match(pattern: &str, text: &str) -> bool {
    let mut tokens = Vec::new();
    let pattern_bytes = pattern.as_bytes();
    let mut i = 0;
    while i < pattern_bytes.len() {
        match pattern_bytes[i] {
            b'*' => {
                let start = i;
                while i < pattern_bytes.len() && pattern_bytes[i] == b'*' {
                    i += 1;
                }
                if i - start >= 2 {
                    let at_segment_start = start == 0 || pattern_bytes[start - 1] == b'/';
                    if at_segment_start && pattern_bytes.get(i) == Some(&b'/') {
                        i += 1;
                        tokens.push(GlobToken::DoubleStarSlash);
                    } else {
                        tokens.push(GlobToken::DoubleStar);
                    }
                } else {
                    tokens.push(GlobToken::StarNonSlash);
                }
            }
            b'?' => {
                i += 1;
                tokens.push(GlobToken::AnyNonSlash);
            }
            byte => {
                i += 1;
                tokens.push(GlobToken::Literal(byte));
            }
        }
    }

    let text_bytes = text.as_bytes();
    let mut prev = vec![false; text_bytes.len() + 1];
    let mut next = vec![false; text_bytes.len() + 1];
    prev[0] = true;

    for token in tokens {
        next.fill(false);
        match token {
            GlobToken::Literal(expected) => {
                for j in 0..text_bytes.len() {
                    if prev[j] && text_bytes[j] == expected {
                        next[j + 1] = true;
                    }
                }
            }
            GlobToken::AnyNonSlash => {
                for j in 0..text_bytes.len() {
                    if prev[j] && text_bytes[j] != b'/' {
                        next[j + 1] = true;
                    }
                }
            }
            GlobToken::StarNonSlash => {
                for j in 0..=text_bytes.len() {
                    if prev[j] || (j > 0 && next[j - 1] && text_bytes[j - 1] != b'/') {
                        next[j] = true;
                    }
                }
            }
            GlobToken::DoubleStar => {
                let mut seen = false;
                for j in 0..=text_bytes.len() {
                    seen |= prev[j];
                    next[j] = seen;
                }
            }
            GlobToken::DoubleStarSlash => {
                for j in 0..=text_bytes.len() {
                    if prev[j] {
                        next[j] = true;
                        let mut k = j;
                        while k < text_bytes.len() {
                            if text_bytes[k] == b'/' {
                                next[k + 1] = true;
                            }
                            k += 1;
                        }
                    }
                }
            }
        }
        std::mem::swap(&mut prev, &mut next);
    }
    prev[text_bytes.len()]
}
