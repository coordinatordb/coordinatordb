/*! Case-sensitive LIKE matching with percent and underscore wildcards. */

#[derive(Debug)]
enum Token {
    Any,
    One,
    Literal(char),
}

/** A trailing escape yields an error even when it follows a wildcard. */
fn tokens(pattern: &str, escape: Option<char>) -> impl Iterator<Item = Result<Token, ()>> + '_ {
    let mut chars = pattern.chars();
    std::iter::from_fn(move || {
        let ch = chars.next()?;
        Some(if escape == Some(ch) {
            chars.next().map(Token::Literal).ok_or(())
        } else {
            Ok(match ch {
                '%' => Token::Any,
                '_' => Token::One,
                ch => Token::Literal(ch),
            })
        })
    })
}

/** The leading literal bytes required by a valid LIKE pattern. Matching decodes invalid
 * UTF-8 lossily, so a replacement character cannot constrain the original bytes. */
pub fn like_prefix(pattern: &str, escape: char) -> Option<String> {
    let mut prefix = String::new();
    let mut leading = true;
    for token in tokens(pattern, Some(escape)) {
        match token.ok()? {
            Token::Literal(ch) if leading && ch != char::REPLACEMENT_CHARACTER => prefix.push(ch),
            _ => leading = false,
        }
    }
    Some(prefix)
}

/**
 * Match the complete text. Percent consumes any number of characters, underscore one.
 * ESCAPE makes the next pattern character literal; callers reject a trailing escape.
 * Matching uses one wildcard backtrack point and does not recurse.
 */
pub fn like_matches(text: &str, pattern: &str, escape: Option<char>) -> bool {
    let Ok(tokens) = tokens(pattern, escape).collect::<Result<Vec<_>, _>>() else {
        return false;
    };
    matches_tokens(text, &tokens)
}

/** A literal pattern bound once and shared by all workers evaluating a query. */
#[derive(Debug)]
pub struct LikePattern(Matcher);

#[derive(Debug)]
enum Matcher {
    Equal(Vec<u8>),
    Prefix(Vec<u8>),
    Suffix(Vec<u8>),
    Contains(Box<memchr::memmem::Finder<'static>>),
    SuffixPattern(Vec<Token>),
    Wildcards(Vec<Token>),
}

impl LikePattern {
    /** Invalid patterns remain on the scalar path so errors are raised only for evaluated rows. */
    pub fn compile(pattern: &[u8], escape: char) -> Option<Self> {
        let pattern = String::from_utf8_lossy(pattern);
        let tokens = tokens(&pattern, Some(escape))
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let leading = matches!(tokens.first(), Some(Token::Any));
        let trailing = matches!(tokens.last(), Some(Token::Any));
        let start = tokens
            .iter()
            .position(|t| !matches!(t, Token::Any))
            .unwrap_or(tokens.len());
        let end = tokens
            .iter()
            .rposition(|t| !matches!(t, Token::Any))
            .map_or(start, |i| i + 1);
        let text = tokens[start..end]
            .iter()
            .map(|token| match token {
                Token::Literal(c) if *c != char::REPLACEMENT_CHARACTER => Some(*c),
                _ => None,
            })
            .collect::<Option<String>>();
        Some(Self(match text {
            None if leading
                && !trailing
                && !tokens[start..].iter().any(|t| matches!(t, Token::Any)) =>
            {
                Matcher::SuffixPattern(tokens.into_iter().skip(start).rev().collect())
            }
            None => Matcher::Wildcards(tokens),
            Some(s) => match (leading, trailing) {
                (false, false) => Matcher::Equal(s.into_bytes()),
                (true, false) => Matcher::Suffix(s.into_bytes()),
                (false, true) => Matcher::Prefix(s.into_bytes()),
                (true, true) => Matcher::Contains(Box::new(
                    memchr::memmem::Finder::new(s.as_bytes()).into_owned(),
                )),
            },
        }))
    }

    pub fn matches(&self, bytes: &[u8]) -> bool {
        match &self.0 {
            Matcher::Equal(s) => bytes == s,
            Matcher::Prefix(s) => bytes.starts_with(s),
            Matcher::Suffix(s) => bytes.ends_with(s),
            Matcher::Contains(finder) => finder.find(bytes).is_some(),
            Matcher::SuffixPattern(suffix) => matches_suffix(bytes, suffix),
            Matcher::Wildcards(tokens) => matches_tokens(&String::from_utf8_lossy(bytes), tokens),
        }
    }

    /** Search contiguous string data for a literal substring. Row ends prevent a
     * match from crossing a value, including a run of zero-length values. */
    pub(crate) fn substring_mask(
        &self,
        column: &coordinator_columns::Column,
        negated: bool,
    ) -> Option<Vec<u8>> {
        use coordinator_columns::{ColumnView, RowSelection};
        let Matcher::Contains(finder) = &self.0 else {
            return None;
        };
        let (buffer, selection) = column.buffer()?;
        let view = buffer.view();
        if view.nulls.is_some() {
            return None;
        }
        let ColumnView::Strings { ends, bytes } = view.values else {
            return None;
        };
        let (start, end) = match selection {
            RowSelection::All => (0, column.len()),
            RowSelection::Range { start, end } => (*start as usize, *end as usize),
            RowSelection::Indices(_) => return None,
        };
        let width = finder.needle().len();
        if width == 0 {
            return Some(vec![u8::from(!negated); end - start]);
        }
        let mut mask = vec![u8::from(negated); end - start];
        if start == end {
            return Some(mask);
        }
        let mut pos = start.checked_sub(1).map_or(0, |row| ends.end(row));
        let limit = ends.end(end - 1);
        let mut row = start;
        while let Some(offset) = finder.find(&bytes[pos..limit]) {
            let hit = pos + offset;
            while ends.end(row) <= hit {
                row += 1;
            }
            pos = ends.end(row);
            if hit + width <= pos {
                mask[row - start] = u8::from(!negated);
            }
            row += 1;
        }
        Some(mask)
    }
}

/** A leading percent absorbs the unused prefix. Match the fixed-width tail from
 * the end, preserving one-character wildcards and lossy UTF-8 decoding. */
fn matches_suffix(mut bytes: &[u8], reversed: &[Token]) -> bool {
    for (index, token) in reversed.iter().enumerate() {
        let Some((&last, prefix)) = bytes.split_last() else {
            return false;
        };
        if !last.is_ascii() {
            let text = String::from_utf8_lossy(bytes);
            let mut chars = text.chars().rev();
            return reversed[index..].iter().all(|token| {
                chars.next().is_some_and(|ch| match token {
                    Token::Literal(expected) => ch == *expected,
                    Token::One => true,
                    Token::Any => unreachable!(),
                })
            });
        }
        if let Token::Literal(expected) = token
            && char::from(last) != *expected
        {
            return false;
        }
        bytes = prefix;
    }
    true
}

fn matches_tokens(text: &str, tokens: &[Token]) -> bool {
    let (mut at, mut term, mut retry) = (0, 0, None);
    while at < text.len() {
        let ch = text[at..]
            .chars()
            .next()
            .expect("character at a valid offset");
        match tokens.get(term) {
            Some(Token::Literal(c)) if *c == ch => {
                at += ch.len_utf8();
                term += 1;
            }
            Some(Token::One) => {
                at += ch.len_utf8();
                term += 1;
            }
            Some(Token::Any) => {
                term += 1;
                retry = Some((term, at));
            }
            _ => match retry {
                Some((after, consumed)) if consumed < text.len() => {
                    let ch = text[consumed..]
                        .chars()
                        .next()
                        .expect("wildcard retry character");
                    at = consumed + ch.len_utf8();
                    term = after;
                    retry = Some((after, at));
                }
                _ => return false,
            },
        }
    }
    while matches!(tokens.get(term), Some(Token::Any)) {
        term += 1;
    }
    term == tokens.len()
}

#[cfg(test)]
mod tests {
    use super::{LikePattern, like_matches, like_prefix};

    #[test]
    fn compiled_like_preserves_scalar_matching() {
        for pattern in [
            "", "%", "a", "a%", "%é", "%a%", "%a_b%", "é_!%", "%�", "a%%b",
        ] {
            let compiled = LikePattern::compile(pattern.as_bytes(), '!').unwrap();
            for text in [
                b"".as_slice(),
                b"a",
                "aéb".as_bytes(),
                "éa%".as_bytes(),
                b"a\xff",
                b"\x80",
            ] {
                assert_eq!(
                    compiled.matches(text),
                    like_matches(&String::from_utf8_lossy(text), pattern, Some('!'))
                );
            }
        }
        assert!(LikePattern::compile(b"a!", '!').is_none());
    }

    #[test]
    fn index_prefix_respects_escapes_and_lossy_text_decoding() {
        assert_eq!(like_prefix("ab!%c_%", '!').as_deref(), Some("ab%c"));
        assert_eq!(like_prefix("é�tail%", '!').as_deref(), Some("é"));
        assert_eq!(like_prefix("_x", '!').as_deref(), Some(""));
        assert_eq!(like_prefix("ok%!", '!'), None);
    }
    #[test]
    fn native_like_is_case_sensitive_and_character_based() {
        assert!(like_matches("café", "caf_", None));
        assert!(!like_matches("Hello", "h%", None));
        assert!(like_matches("a%b", "a\\%b", Some('\\')));
        assert!(!like_matches("abc", "a_", None));
        assert!(like_matches("mississippi", "m%i%i%i%", None));
        assert!(!like_matches(
            &"a".repeat(10_000),
            &format!("{}b", "%".repeat(32)),
            None
        ));
    }
}
