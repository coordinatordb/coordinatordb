/*!
 * What the collation tests and the bench share: reading the corpus files of
 * `tests/golden`.
 */

/**
 * The words of a corpus file, one TSV-escaped word per line, unescaped as the engine
 * unescapes a TabSeparated field: `\\`, `\t`, `\0`, and `\xHH`, the last of which
 * writes bytes that are not UTF-8.
 *
 * # Panics
 *
 * On any other escape, which the corpus files do not use.
 */
pub fn corpus(text: &str) -> Vec<Vec<u8>> {
    text.lines()
        .map(|line| {
            let (bytes, mut word, mut i) = (line.as_bytes(), Vec::new(), 0);
            while i < bytes.len() {
                if bytes[i] != b'\\' {
                    word.push(bytes[i]);
                    i += 1;
                    continue;
                }
                match bytes[i + 1] {
                    b'\\' => word.push(b'\\'),
                    b't' => word.push(b'\t'),
                    b'0' => word.push(0),
                    b'x' => {
                        word.push(u8::from_str_radix(&line[i + 2..i + 4], 16).unwrap());
                        i += 2;
                    }
                    other => panic!("{line}: unknown escape \\{}", other as char),
                }
                i += 2;
            }
            word
        })
        .collect()
}
