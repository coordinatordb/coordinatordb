/*!
 * Regular expressions for `JSON` type path filters (`SKIP REGEXP '...'`), matched
 * without backtracking. [`Regex`] checks whether a path contains a match.
 *
 * The supported RE2 syntax below compiles to a program for a Pike VM. It runs every
 * alternative in step over the text rather than trying them one after another,
 * taking time linear in the input for a fixed pattern.
 *
 * | Syntax | Matches |
 * |---|---|
 * | `x`, `\.`, `\\`, `\n`, `\t`, `\x41`, `\x{263A}` | that character |
 * | `.` | any character but a newline (with the `s` flag, any) |
 * | `[abc]`, `[a-z]`, `[^a-z]`, `[[:alpha:]]` | a character of the class, or not of it |
 * | `\d`, `\w`, `\s` and `\D`, `\W`, `\S` | a digit, a word character, a space, or not |
 * | `xy`, `x\|y`, `(x)`, `(?:x)`, `(?P<name>x)` | sequence, alternation, groups |
 * | `x*`, `x+`, `x?`, `x{n}`, `x{n,}`, `x{n,m}`, and each with `?` after | repetition |
 * | `^`, `$`, `\A`, `\z`, `\b`, `\B` | the start or end of the text (of a line with the `m` flag), a word boundary or not |
 * | `(?i)`, `(?s)`, `(?m)`, `(?i:x)`, `(?-i)` | the flags: case-insensitive, dot matches newline, multi-line |
 *
 * A repetition count is at most 1000, as in RE2. The text is matched as UTF-8 characters;
 * a byte that is not valid UTF-8 is one character of its own.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::Regex;
 *
 * let re = Regex::new(r"^a\.(b|c)+$").unwrap();
 * assert!(re.is_match("a.bcb"));
 * assert!(!re.is_match("a.bd"));
 * assert!(Regex::new("b").unwrap().is_match("abc"));
 * assert!(Regex::new("(?i)ABC").unwrap().is_match("xabcx"));
 * assert!(Regex::new("a{1001}").is_err());
 * ```
 */

/** The largest count a repetition may give, as in RE2. */
const MAX_REPEAT: u32 = 1000;

/** The most instructions a compiled pattern may have, so a pattern cannot grow without bound. */
const MAX_PROGRAM: usize = 100_000;

/** Maximum group nesting depth so deeply nested patterns cannot overflow the call stack. */
const MAX_DEPTH: usize = 256;

/**
 * A compiled regular expression (see the module documentation). Two are equal, and
 * ordered, as their patterns are: the program is a function of the pattern.
 */
#[derive(Debug, Clone)]
pub struct Regex {
    /** The program the pattern compiles to. */
    program: Vec<Inst>,
    /** The pattern as written, for messages. */
    pattern: Box<str>,
    /** The number of capturing groups, excluding group zero. */
    captures: usize,
    /** A repeated character class anchored to the absolute end of the input. */
    suffix: Option<(Class, usize)>,
}

/** Working memory reused across boolean searches in the same input block. */
#[derive(Default)]
pub struct RegexScratch {
    chars: Vec<char>,
    states: Vec<usize>,
    stack: Vec<usize>,
    seen: Vec<bool>,
}

/** One leftmost-first match and its capture spans as UTF-8 byte offsets. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegexMatch {
    pub start: usize,
    pub end: usize,
    groups: Box<[Option<(usize, usize)>]>,
}

impl RegexMatch {
    /** The span of capture `index`, or `None` when that group did not participate. */
    pub fn group(&self, index: usize) -> Option<(usize, usize)> {
        self.groups.get(index).copied().flatten()
    }
}

impl Regex {
    /**
     * Compile `pattern`.
     *
     * # Errors
     *
     * A message saying what is wrong when `pattern` is not a regular expression of the
     * syntax in the module documentation: an unclosed group or class, a repetition of
     * nothing, a count above 1000, an unknown escape, ... The caller gives it the code
     * of its context.
     */
    pub fn new(pattern: &str) -> std::result::Result<Regex, String> {
        let mut parser = Parser {
            chars: pattern.chars().collect(),
            pos: 0,
            flags: Flags::default(),
            captures: 0,
            depth: 0,
        };
        let node = parser.alternation()?;
        if parser.pos < parser.chars.len() {
            return Err(format!(
                "unexpected ) at position {} in {pattern:?}",
                parser.pos
            ));
        }
        let mut program = Vec::new();
        compile(&node, &mut program)?;
        program.push(Inst::Match);
        let suffix = match &node {
            Node::Concat(parts) => match parts.as_slice() {
                [
                    Node::Repeat {
                        node,
                        min,
                        max: None,
                        ..
                    },
                    Node::Assert(Assertion::End { multi_line: false }),
                ] => match node.as_ref() {
                    Node::Class(class) => Some((class.clone(), *min as usize)),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        Ok(Regex {
            program,
            suffix,
            pattern: pattern.into(),
            captures: parser.captures,
        })
    }

    /** The pattern this was compiled from. */
    pub fn as_str(&self) -> &str {
        &self.pattern
    }

    /** The number of capturing groups in the pattern, excluding group zero. */
    pub fn capture_count(&self) -> usize {
        self.captures
    }

    /**
     * Whether `text` contains a match anywhere (RE2's `PartialMatch`); anchor the
     * pattern with `^` and `$` to ask about the whole text.
     */
    pub fn is_match(&self, text: &str) -> bool {
        self.is_match_with(text, &mut RegexScratch::default())
    }

    /** Search with caller-owned scratch space. Early matches leave it reusable. */
    pub fn is_match_with(&self, text: &str, scratch: &mut RegexScratch) -> bool {
        let RegexScratch {
            chars,
            states,
            stack,
            seen,
        } = scratch;
        chars.clear();
        chars.extend(text.chars());
        states.clear();
        stack.clear();
        seen.resize(self.program.len(), false);
        for at in 0..=chars.len() {
            seen.fill(false);
            std::mem::swap(states, stack);
            stack.push(0);
            while let Some(pc) = stack.pop() {
                if seen[pc] {
                    continue;
                }
                seen[pc] = true;
                match &self.program[pc] {
                    Inst::Class(_) => {
                        if chars.get(at).is_some_and(|&c| self.program[pc].accepts(c)) {
                            states.push(pc + 1);
                        }
                    }
                    Inst::Jump(to) => stack.push(*to),
                    Inst::Split(first, second) => {
                        stack.push(*second);
                        stack.push(*first);
                    }
                    Inst::Assert(assertion) => {
                        if assertion.holds(chars, at) {
                            stack.push(pc + 1);
                        }
                    }
                    Inst::Save(_) => stack.push(pc + 1),
                    Inst::Match => return true,
                }
            }
        }
        false
    }

    /**
     * The leftmost-first match at or after byte offset `start`, including capture spans.
     * Assertions see the whole original string, so `^` never becomes anchored at `start`.
     */
    pub fn find_at(&self, text: &str, start: usize) -> Option<RegexMatch> {
        self.find_impl(text, start, false)
    }

    /** The leftmost-first match that covers the whole string, including capture spans. */
    pub fn find_full(&self, text: &str) -> Option<RegexMatch> {
        self.find_impl(text, 0, true)
    }

    /** Return the first capturing group, or the whole match for patterns without
     * captures. The returned slice borrows the original UTF-8 text. */
    pub fn extract_first<'a>(&self, text: &'a str) -> Option<&'a str> {
        if let Some((class, min)) = &self.suffix {
            return class.suffix_start(text, *min).map(|start| &text[start..]);
        }
        let found = self.find_at(text, 0)?;
        let (start, end) = found.group(usize::from(self.captures != 0))?;
        Some(&text[start..end])
    }

    fn find_impl(&self, text: &str, start: usize, full: bool) -> Option<RegexMatch> {
        if start > text.len() || !text.is_char_boundary(start) {
            return None;
        }
        if let Some((class, min)) = &self.suffix {
            let begin = start + class.suffix_start(&text[start..], *min)?;
            return (!full || begin == 0).then(|| RegexMatch {
                start: begin,
                end: text.len(),
                groups: Box::new([Some((begin, text.len()))]),
            });
        }
        let mut chars = Vec::with_capacity(text.len());
        let mut offsets = Vec::with_capacity(text.len() + 1);
        for (offset, c) in text.char_indices() {
            offsets.push(offset);
            chars.push(c);
        }
        offsets.push(text.len());
        let mut failed = std::collections::HashSet::new();
        let end_at = if full { 0 } else { chars.len() };
        for at in 0..=end_at {
            if offsets[at] < start {
                continue;
            }
            let mut spans = vec![None; (self.captures + 1) * 2].into_boxed_slice();
            spans[0] = Some(at);
            let mut stack = vec![Frame { pc: 0, at, spans }];
            while let Some(frame) = stack.pop() {
                let pc = frame.pc;
                let at = frame.at;
                if !failed.insert((pc, at)) {
                    continue;
                }
                match &self.program[pc] {
                    Inst::Jump(to) => stack.push(frame.with_pc(*to)),
                    Inst::Split(first, second) => {
                        stack.push(frame.with_pc(*second));
                        stack.push(frame.with_pc(*first));
                    }
                    Inst::Assert(assertion) => {
                        if assertion.holds(&chars, at) {
                            stack.push(frame.with_pc(pc + 1));
                        }
                    }
                    Inst::Save(slot) => {
                        let mut spans = frame.spans;
                        spans[*slot] = Some(at);
                        stack.push(Frame {
                            pc: pc + 1,
                            at,
                            spans,
                        });
                    }
                    Inst::Class(class) => {
                        if at < chars.len() && class.contains(chars[at]) {
                            stack.push(Frame {
                                pc: pc + 1,
                                at: at + 1,
                                spans: frame.spans,
                            });
                        }
                    }
                    Inst::Match if !full || (at == chars.len() && frame.spans[0] == Some(0)) => {
                        let mut spans = frame.spans;
                        spans[1] = Some(at);
                        let groups: Box<[Option<(usize, usize)>]> = (0..=self.captures)
                            .map(|group| {
                                Some((offsets[spans[group * 2]?], offsets[spans[group * 2 + 1]?]))
                            })
                            .collect();
                        return Some(RegexMatch {
                            start: groups[0].unwrap_or((offsets[at], offsets[at])).0,
                            end: offsets[at],
                            groups,
                        });
                    }
                    Inst::Match => {}
                }
            }
        }
        None
    }
}

#[derive(Clone)]
struct Frame {
    pc: usize,
    at: usize,
    spans: Box<[Option<usize>]>,
}

impl Frame {
    fn with_pc(&self, pc: usize) -> Self {
        Self {
            pc,
            at: self.at,
            spans: self.spans.clone(),
        }
    }
}

impl PartialEq for Regex {
    fn eq(&self, other: &Regex) -> bool {
        self.pattern == other.pattern
    }
}

impl Eq for Regex {}

impl PartialOrd for Regex {
    fn partial_cmp(&self, other: &Regex) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Regex {
    fn cmp(&self, other: &Regex) -> std::cmp::Ordering {
        self.pattern.cmp(&other.pattern)
    }
}

impl std::hash::Hash for Regex {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.pattern.hash(state);
    }
}

/** One instruction of a compiled program. */
#[derive(Debug, Clone)]
enum Inst {
    /** Read one character the class takes. */
    Class(Class),
    /** Go on at both targets, the first preferred. */
    Split(usize, usize),
    /** Go on at the target. */
    Jump(usize),
    /** Go on only where the assertion holds. */
    Assert(Assertion),
    /** Record the current character position in a capture slot. */
    Save(usize),
    /** The pattern matched. */
    Match,
}

impl Inst {
    fn accepts(&self, c: char) -> bool {
        matches!(self, Inst::Class(class) if class.contains(c))
    }
}

/** A set of characters: ranges, possibly negated, possibly folding case. */
#[derive(Debug, Clone, PartialEq)]
struct Class {
    ranges: Vec<(char, char)>,
    negated: bool,
    fold_case: bool,
}

impl Class {
    fn suffix_start(&self, text: &str, min: usize) -> Option<usize> {
        if !self.fold_case
            && !self.negated
            && let [(lo, hi)] = self.ranges.as_slice()
            && hi.is_ascii()
        {
            // Every matching character occupies one byte. A non-ASCII
            // character stops the scan before any of its bytes are consumed.
            let range = *lo as u8..=*hi as u8;
            let start = text
                .as_bytes()
                .iter()
                .rposition(|b| !range.contains(b))
                .map_or(0, |i| i + 1);
            return (text.len() - start >= min).then_some(start);
        }
        let mut start = text.len();
        let mut count = 0;
        for (offset, ch) in text.char_indices().rev() {
            if !self.contains(ch) {
                break;
            }
            start = offset;
            count += 1;
        }
        (count >= min).then_some(start)
    }

    fn single(c: char, fold_case: bool) -> Class {
        Class {
            ranges: vec![(c, c)],
            negated: false,
            fold_case,
        }
    }

    fn contains(&self, c: char) -> bool {
        let within = |c: char| self.ranges.iter().any(|&(lo, hi)| lo <= c && c <= hi);
        let mut found = within(c);
        if !found && self.fold_case {
            found = c.to_lowercase().any(within) || c.to_uppercase().any(within);
        }
        found != self.negated
    }
}

/** A condition on the position between two characters. */
#[derive(Debug, Clone, Copy, PartialEq)]
enum Assertion {
    /** The start of the text, or of a line in multi-line mode. */
    Start { multi_line: bool },
    /** The end of the text, or of a line in multi-line mode. */
    End { multi_line: bool },
    /** A word character on one side only. */
    WordBoundary,
    /** A word character on both sides or neither. */
    NotWordBoundary,
}

impl Assertion {
    fn holds(self, chars: &[char], at: usize) -> bool {
        let before = at.checked_sub(1).map(|i| chars[i]);
        let after = chars.get(at).copied();
        match self {
            Assertion::Start { multi_line } => at == 0 || (multi_line && before == Some('\n')),
            Assertion::End { multi_line } => {
                at == chars.len() || (multi_line && after == Some('\n'))
            }
            Assertion::WordBoundary => before.is_some_and(is_word) != after.is_some_and(is_word),
            Assertion::NotWordBoundary => before.is_some_and(is_word) == after.is_some_and(is_word),
        }
    }
}

/** RE2's word characters: ASCII letters, digits, and `_`. */
fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/** A parsed pattern. */
#[derive(Debug, Clone)]
enum Node {
    Empty,
    Class(Class),
    Assert(Assertion),
    Concat(Vec<Node>),
    Alternate(Vec<Node>),
    Group(usize, Box<Node>),
    Repeat {
        node: Box<Node>,
        min: u32,
        max: Option<u32>,
        greedy: bool,
    },
}

/** The flags in force at a point of the pattern. */
#[derive(Debug, Clone, Copy, Default)]
struct Flags {
    /** `i`: letters match either case. */
    fold_case: bool,
    /** `s`: `.` matches a newline too. */
    dot_all: bool,
    /** `m`: `^` and `$` match at line boundaries too. */
    multi_line: bool,
    /** `U`: swap greedy and ungreedy quantifiers (`a*` ungreedy, `a*?` greedy). */
    ungreedy: bool,
}

/** A recursive-descent parser of the pattern's characters. */
struct Parser {
    chars: Vec<char>,
    pos: usize,
    flags: Flags,
    captures: usize,
    depth: usize,
}

impl Parser {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn eat(&mut self, c: char) -> bool {
        let next = self.peek() == Some(c);
        self.pos += next as usize;
        next
    }

    fn next(&mut self) -> Result<char, String> {
        let c = self
            .peek()
            .ok_or_else(|| "the pattern ends too soon".to_string())?;
        self.pos += 1;
        Ok(c)
    }

    /** `a|b|...` up to the end or a `)`. */
    fn alternation(&mut self) -> Result<Node, String> {
        let mut branches = vec![self.concatenation()?];
        while self.eat('|') {
            branches.push(self.concatenation()?);
        }
        Ok(if branches.len() == 1 {
            branches.pop().unwrap_or(Node::Empty)
        } else {
            Node::Alternate(branches)
        })
    }

    /** A sequence of repeated atoms up to a `|`, a `)`, or the end. */
    fn concatenation(&mut self) -> Result<Node, String> {
        let mut items = Vec::new();
        while let Some(c) = self.peek() {
            if c == '|' || c == ')' {
                break;
            }
            let Some(atom) = self.atom()? else { continue };
            let atom = self.repetition(atom)?;
            items.push(atom);
        }
        Ok(match items.len() {
            0 => Node::Empty,
            1 => items.pop().unwrap_or(Node::Empty),
            _ => Node::Concat(items),
        })
    }

    /** The repetition operators after `atom`, if any. */
    fn repetition(&mut self, mut atom: Node) -> Result<Node, String> {
        // `(a*)*` repeats a group; `a**` repeats a repetition, which RE2 refuses.
        let mut repeated = false;
        loop {
            let (min, max) = match self.peek() {
                Some('{') => match self.counts()? {
                    Some(counts) => counts,
                    None => return Ok(atom),
                },
                Some(c @ ('*' | '+' | '?')) => {
                    self.pos += 1;
                    match c {
                        '*' => (0, None),
                        '+' => (1, None),
                        _ => (0, Some(1)),
                    }
                }
                _ => return Ok(atom),
            };
            if repeated {
                return Err("a repetition operator repeats a repetition".to_string());
            }
            repeated = true;
            let greedy = (!self.eat('?')) ^ self.flags.ungreedy;
            atom = Node::Repeat {
                node: Box::new(atom),
                min,
                max,
                greedy,
            };
        }
    }

    /**
     * `{n}`, `{n,}`, or `{n,m}` at the cursor, consumed; `None` (nothing consumed) when
     * the `{` starts no count and is a literal, as in RE2.
     */
    fn counts(&mut self) -> Result<Option<(u32, Option<u32>)>, String> {
        let start = self.pos;
        self.pos += 1;
        let number = |p: &mut Parser| {
            let from = p.pos;
            while p.peek().is_some_and(|c| c.is_ascii_digit()) {
                p.pos += 1;
            }
            let digits: String = p.chars[from..p.pos].iter().collect();
            (!digits.is_empty()).then(|| digits.parse::<u32>().unwrap_or(u32::MAX))
        };
        let Some(min) = number(self) else {
            self.pos = start;
            return Ok(None);
        };
        let max = if self.eat(',') {
            number(self)
        } else {
            Some(min)
        };
        if !self.eat('}') {
            self.pos = start;
            return Ok(None);
        }
        if min > MAX_REPEAT || max.is_some_and(|m| m > MAX_REPEAT) {
            return Err(format!("a repetition count above {MAX_REPEAT}"));
        }
        if max.is_some_and(|m| m < min) {
            return Err(format!(
                "the repetition {{{min},{}}} has its counts reversed",
                max.unwrap_or(0)
            ));
        }
        Ok(Some((min, max)))
    }

    /** One atom; `None` for a flag group such as `(?i)`, which only changes the flags. */
    fn atom(&mut self) -> Result<Option<Node>, String> {
        let flags = self.flags;
        let c = self.next()?;
        Ok(Some(match c {
            '.' => {
                let class = if flags.dot_all {
                    Class {
                        ranges: vec![('\0', char::MAX)],
                        negated: false,
                        fold_case: false,
                    }
                } else {
                    Class {
                        ranges: vec![('\n', '\n')],
                        negated: true,
                        fold_case: false,
                    }
                };
                Node::Class(class)
            }
            '^' => Node::Assert(Assertion::Start {
                multi_line: flags.multi_line,
            }),
            '$' => Node::Assert(Assertion::End {
                multi_line: flags.multi_line,
            }),
            '[' => Node::Class(self.class()?),
            '(' => return self.group(),
            '\\' => self.escape(false)?,
            '*' | '+' | '?' => return Err(format!("the repetition operator {c} repeats nothing")),
            c => Node::Class(Class::single(c, flags.fold_case)),
        }))
    }

    /** A group after its `(`: capturing, noncapturing, or a flag group. */
    fn group(&mut self) -> Result<Option<Node>, String> {
        if self.depth >= MAX_DEPTH {
            return Err("the pattern is nested too deeply".to_string());
        }
        let outer = self.flags;
        let capturing = if self.eat('?') {
            if self.eat('P') || self.peek() == Some('<') {
                if !self.eat('<') {
                    return Err("a named group needs <name>".to_string());
                }
                let name_start = self.pos;
                while self.peek().is_some_and(is_word) {
                    self.pos += 1;
                }
                if self.pos == name_start || !self.eat('>') {
                    return Err("invalid or unclosed group name".to_string());
                }
                true
            } else {
                let mut on = true;
                loop {
                    match self.next()? {
                        'i' => self.flags.fold_case = on,
                        's' => self.flags.dot_all = on,
                        'm' => self.flags.multi_line = on,
                        'U' => self.flags.ungreedy = on,
                        '-' if on => on = false,
                        ')' => return Ok(None),
                        ':' => break,
                        c => return Err(format!("unknown flag {c}")),
                    }
                }
                false
            }
        } else {
            true
        };
        if capturing {
            self.captures += 1;
        }
        let group = self.captures;
        self.depth += 1;
        let node = self.alternation();
        self.depth -= 1;
        let node = node?;
        if !self.eat(')') {
            return Err("a group is not closed".to_string());
        }
        self.flags = outer;
        if capturing {
            Ok(Some(Node::Group(group, Box::new(node))))
        } else {
            Ok(Some(node))
        }
    }

    /** `[...]` after its `[`. */
    fn class(&mut self) -> Result<Class, String> {
        let negated = self.eat('^');
        let mut ranges = Vec::new();
        let mut first = true;
        loop {
            let c = self
                .next()
                .map_err(|_| "a character class is not closed".to_string())?;
            if c == ']' && !first {
                break;
            }
            first = false;
            if c == '[' && self.eat(':') {
                ranges.extend(self.named_class()?);
                continue;
            }
            let lo = if c == '\\' {
                match self.escape(true)? {
                    Node::Class(class)
                        if class.ranges.len() == 1
                            && !class.negated
                            && class.ranges[0].0 == class.ranges[0].1 =>
                    {
                        class.ranges[0].0
                    }
                    Node::Class(class) => {
                        if class.negated {
                            ranges.extend(complement(&class.ranges));
                        } else {
                            ranges.extend(class.ranges);
                        }
                        continue;
                    }
                    _ => return Err("an assertion inside a character class".to_string()),
                }
            } else {
                c
            };
            if self.peek() == Some('-') && self.chars.get(self.pos + 1).is_some_and(|&n| n != ']') {
                self.pos += 1;
                let hi = match self.next()? {
                    '\\' => match self.escape(true)? {
                        Node::Class(class)
                            if class.ranges.len() == 1
                                && class.ranges[0].0 == class.ranges[0].1 =>
                        {
                            class.ranges[0].0
                        }
                        _ => return Err("a class range ends in a class".to_string()),
                    },
                    hi => hi,
                };
                if hi < lo {
                    return Err(format!("the class range {lo}-{hi} is reversed"));
                }
                ranges.push((lo, hi));
            } else {
                ranges.push((lo, lo));
            }
        }
        Ok(Class {
            ranges,
            negated,
            fold_case: self.flags.fold_case,
        })
    }

    /** `[:name:]` after its `[:`, inside a class. */
    fn named_class(&mut self) -> Result<Vec<(char, char)>, String> {
        let from = self.pos;
        while self.peek().is_some_and(|c| c != ':') {
            self.pos += 1;
        }
        let name: String = self.chars[from..self.pos].iter().collect();
        if !(self.eat(':') && self.eat(']')) {
            return Err("a [:class:] is not closed".to_string());
        }
        Ok(match name.as_str() {
            "alnum" => vec![('0', '9'), ('A', 'Z'), ('a', 'z')],
            "alpha" => vec![('A', 'Z'), ('a', 'z')],
            "ascii" => vec![('\0', '\x7F')],
            "blank" => vec![('\t', '\t'), (' ', ' ')],
            "cntrl" => vec![('\0', '\x1F'), ('\x7F', '\x7F')],
            "digit" => vec![('0', '9')],
            "graph" => vec![('!', '~')],
            "lower" => vec![('a', 'z')],
            "print" => vec![(' ', '~')],
            "punct" => vec![('!', '/'), (':', '@'), ('[', '`'), ('{', '~')],
            "space" => vec![('\t', '\r'), (' ', ' ')],
            "upper" => vec![('A', 'Z')],
            "word" => vec![('0', '9'), ('A', 'Z'), ('a', 'z'), ('_', '_')],
            "xdigit" => vec![('0', '9'), ('A', 'F'), ('a', 'f')],
            other => return Err(format!("unknown character class [:{other}:]")),
        })
    }

    /** An escape after its `\`; `in_class` refuses the assertions. */
    fn escape(&mut self, in_class: bool) -> Result<Node, String> {
        let fold = self.flags.fold_case;
        let class = |ranges: Vec<(char, char)>, negated: bool| {
            Node::Class(Class {
                ranges,
                negated,
                fold_case: false,
            })
        };
        let c = self
            .next()
            .map_err(|_| "the pattern ends in \\".to_string())?;
        Ok(match c {
            'd' => class(vec![('0', '9')], false),
            'D' => class(vec![('0', '9')], true),
            's' => class(vec![('\t', '\n'), ('\x0C', '\r'), (' ', ' ')], false),
            'S' => class(vec![('\t', '\n'), ('\x0C', '\r'), (' ', ' ')], true),
            'w' => class(vec![('0', '9'), ('A', 'Z'), ('a', 'z'), ('_', '_')], false),
            'W' => class(vec![('0', '9'), ('A', 'Z'), ('a', 'z'), ('_', '_')], true),
            'A' if !in_class => Node::Assert(Assertion::Start { multi_line: false }),
            'z' if !in_class => Node::Assert(Assertion::End { multi_line: false }),
            'b' if !in_class => Node::Assert(Assertion::WordBoundary),
            'B' if !in_class => Node::Assert(Assertion::NotWordBoundary),
            'n' => Node::Class(Class::single('\n', false)),
            't' => Node::Class(Class::single('\t', false)),
            'r' => Node::Class(Class::single('\r', false)),
            'f' => Node::Class(Class::single('\x0C', false)),
            'v' => Node::Class(Class::single('\x0B', false)),
            'a' => Node::Class(Class::single('\x07', false)),
            'x' => Node::Class(Class::single(self.hex_escape()?, fold)),
            c if c.is_ascii_punctuation() => Node::Class(Class::single(c, fold)),
            c => return Err(format!("unknown escape \\{c}")),
        })
    }

    /** The character of `\xHH` or `\x{H...}` after its `\x`. */
    fn hex_escape(&mut self) -> Result<char, String> {
        let digits: String = if self.eat('{') {
            let from = self.pos;
            while self.peek().is_some_and(|c| c != '}') {
                self.pos += 1;
            }
            let digits = self.chars[from..self.pos].iter().collect();
            if !self.eat('}') {
                return Err("\\x{ is not closed".to_string());
            }
            digits
        } else {
            let from = self.pos;
            self.pos = (self.pos + 2).min(self.chars.len());
            self.chars[from..self.pos].iter().collect()
        };
        u32::from_str_radix(&digits, 16)
            .ok()
            .and_then(char::from_u32)
            .ok_or_else(|| format!("\\x{digits} is not a character"))
    }
}

/** Previous Unicode scalar value before `c`, skipping the UTF-16 surrogate gap. */
fn prev_char(c: char) -> Option<char> {
    match c as u32 {
        0 => None,
        0xE000 => Some('\u{D7FF}'),
        code => char::from_u32(code - 1),
    }
}

/** Next Unicode scalar value after `c`, skipping the UTF-16 surrogate gap. */
fn next_char(c: char) -> Option<char> {
    match c as u32 {
        0xD7FF => Some('\u{E000}'),
        code => char::from_u32(code + 1),
    }
}

/** The characters not in `ranges`. */
fn complement(ranges: &[(char, char)]) -> Vec<(char, char)> {
    let mut sorted = ranges.to_vec();
    sorted.sort();
    let mut out = Vec::new();
    let mut next = Some('\0');
    for (lo, hi) in sorted {
        if let Some(n) = next
            && n < lo
            && let Some(prev) = prev_char(lo)
        {
            out.push((n, prev));
        }
        next = match next {
            Some(n) if n > hi => Some(n),
            Some(_) => next_char(hi),
            None => None,
        };
    }
    if let Some(n) = next {
        out.push((n, char::MAX));
    }
    out
}

/** Append the instructions of `node` to `program`. */
fn compile(node: &Node, program: &mut Vec<Inst>) -> Result<(), String> {
    if program.len() > MAX_PROGRAM {
        return Err("the pattern is too large".to_string());
    }
    match node {
        Node::Empty => {}
        Node::Class(class) => program.push(Inst::Class(class.clone())),
        Node::Assert(assertion) => program.push(Inst::Assert(*assertion)),
        Node::Group(index, node) => {
            program.push(Inst::Save(index * 2));
            compile(node, program)?;
            program.push(Inst::Save(index * 2 + 1));
        }
        Node::Concat(items) => {
            for item in items {
                compile(item, program)?;
            }
        }
        Node::Alternate(branches) => {
            // split L1, next; L1: branch; jump end; next: split ...
            let mut jumps = Vec::new();
            for (i, branch) in branches.iter().enumerate() {
                if i + 1 < branches.len() {
                    let split = program.len();
                    program.push(Inst::Split(split + 1, 0));
                    compile(branch, program)?;
                    jumps.push(program.len());
                    program.push(Inst::Jump(0));
                    let next = program.len();
                    program[split] = Inst::Split(split + 1, next);
                } else {
                    compile(branch, program)?;
                }
            }
            let end = program.len();
            for j in jumps {
                program[j] = Inst::Jump(end);
            }
        }
        Node::Repeat {
            node,
            min,
            max,
            greedy,
        } => {
            for _ in 0..*min {
                compile(node, program)?;
            }
            let split = |body: usize, out: usize| {
                if *greedy {
                    Inst::Split(body, out)
                } else {
                    Inst::Split(out, body)
                }
            };
            match max {
                None => {
                    // L: split body, out; body; jump L
                    let start = program.len();
                    program.push(Inst::Jump(0));
                    compile(node, program)?;
                    program.push(Inst::Jump(start));
                    let out = program.len();
                    program[start] = split(start + 1, out);
                }
                Some(max) => {
                    // Each optional copy: split body, out.
                    let mut splits = Vec::new();
                    for _ in *min..*max {
                        splits.push(program.len());
                        program.push(Inst::Jump(0));
                        compile(node, program)?;
                    }
                    let out = program.len();
                    for s in splits {
                        program[s] = split(s + 1, out);
                    }
                }
            }
        }
    }
    if program.len() > MAX_PROGRAM {
        return Err("the pattern is too large".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matches(pattern: &str, text: &str) -> bool {
        Regex::new(pattern)
            .unwrap_or_else(|e| panic!("{pattern}: {e}"))
            .is_match(text)
    }

    #[test]
    fn literals_and_partial_match() {
        assert!(matches("abc", "xxabcxx"));
        assert!(!matches("abd", "xxabcxx"));
        assert!(matches("", "anything"));
        assert!(matches("", ""));
        assert!(matches(r"a\.b", "a.b"));
        assert!(!matches(r"a\.b", "axb"));
        assert!(matches("a.b", "axb"));
        assert!(!matches("a.b", "a\nb"));
        assert!(matches("(?s)a.b", "a\nb"));
    }

    #[test]
    fn anchors_and_boundaries() {
        assert!(matches("^a", "ab"));
        assert!(!matches("^b", "ab"));
        assert!(matches("b$", "ab"));
        assert!(!matches("a$", "ab"));
        assert!(matches("^$", ""));
        assert!(!matches("^$", "x"));
        assert!(matches("(?m)^b", "a\nb"));
        assert!(!matches("^b", "a\nb"));
        assert!(matches(r"\bfoo\b", "a foo b"));
        assert!(!matches(r"\bfoo\b", "afoob"));
        assert!(matches(r"\Bo\B", "foo1"));
        assert!(matches(r"\Aab\z", "ab"));
    }

    #[test]
    fn classes() {
        assert!(matches("^[a-c]+$", "abcab"));
        assert!(!matches("^[a-c]+$", "abd"));
        assert!(matches("^[^a-c]+$", "xyz"));
        assert!(matches(r"^\d{3}$", "123"));
        assert!(!matches(r"^\d{3}$", "12a"));
        assert!(matches(r"^[\w.]+$", "a_b.c9"));
        assert!(matches(r"^[[:alpha:]]+$", "abcXYZ"));
        assert!(matches("^[]a]+$", "]a]"));
        assert!(matches("^[a-]+$", "a-a"));
        assert!(matches(r"^[^\d]+$", "abc"));
        assert!(!matches(r"^[\D]+$", "a1"));
        assert!(matches(r"\x41\x{263A}", "A☺"));
        assert!(matches("(?i)^[a-c]+$", "ABC"));
    }

    #[test]
    fn repetition_and_alternation() {
        assert!(matches("^(ab|cd)*$", "abcdab"));
        assert!(!matches("^(ab|cd)*$", "abc"));
        assert!(matches("^a{2,3}$", "aaa"));
        assert!(!matches("^a{2,3}$", "aaaa"));
        assert!(matches("^a{2,}$", "aaaaa"));
        assert!(matches("^a?b+?$", "abb"));
        assert!(matches("^(?:x|y)+z$", "xyxz"));
        assert!(matches("^(?P<n>a)b$", "ab"));
        assert!(matches("^a{1}$", "a"));
        assert!(
            matches("a{,2}", "a{,2}"),
            "a {{ that starts no count is a literal"
        );
        // Linear time: a pattern that backtracking takes exponential time over.
        let text = "a".repeat(64);
        assert!(!matches("^(a|a)*b$", &text));
        assert!(!matches("^(a*)*b$", &text));
    }

    #[test]
    fn flags() {
        assert!(matches("(?i)abc", "ABC"));
        assert!(matches("a(?i:b)c", "aBc"));
        assert!(!matches("a(?i:b)c", "aBC"));
        assert!(matches("(?i)a(?-i)b", "Ab"));
        assert!(!matches("(?i)a(?-i)b", "AB"));
        assert_eq!(
            Regex::new("(?U)<.*>").unwrap().extract_first("<a><b>"),
            Some("<a>")
        );
        assert_eq!(
            Regex::new("(?U)<.*?>").unwrap().extract_first("<a><b>"),
            Some("<a><b>")
        );
        assert_eq!(
            Regex::new("(?U:<.*>)(<.*>)")
                .unwrap()
                .find_at("<a><b><c>", 0)
                .map(|m| (m.group(0), m.group(1))),
            Some((Some((0, 9)), Some((3, 9))))
        );
    }

    #[test]
    fn captures_have_leftmost_first_byte_spans() {
        let regex = Regex::new("(á)(b?)").unwrap();
        assert_eq!(regex.capture_count(), 2);
        let found = regex.find_at("xáb", 0).unwrap();
        assert_eq!((found.start, found.end), (1, 4));
        assert_eq!(found.group(0), Some((1, 4)));
        assert_eq!(found.group(1), Some((1, 3)));
        assert_eq!(found.group(2), Some((3, 4)));
        let found = Regex::new("b").unwrap().find_at("xáb", 3).unwrap();
        assert_eq!((found.start, found.end), (3, 4));
        let unmatched = Regex::new("(a)|(b)").unwrap().find_at("a", 0).unwrap();
        assert_eq!(unmatched.group(2), None);
        assert!(Regex::new("^a").unwrap().find_at("ba", 1).is_none());
    }

    #[test]
    fn nested_captures_are_numbered_by_their_opening_parenthesis() {
        let regex = Regex::new("(a(b))").unwrap();
        let found = regex.find_at("ab", 0).unwrap();
        assert_eq!(found.group(1), Some((0, 2)));
        assert_eq!(found.group(2), Some((1, 2)));
        assert_eq!(Regex::new("a|ab").unwrap().find_at("ab", 0).unwrap().end, 1);
        assert_eq!(Regex::new("ab|a").unwrap().find_at("ab", 0).unwrap().end, 2);
    }

    #[test]
    fn errors() {
        for pattern in [
            "(",
            "(a",
            "a)",
            "[a",
            "*",
            "a**",
            "a{1001}",
            "a{3,2}",
            r"\q",
            "[z-a]",
            "(?x)",
            "(?<>a)",
            "(?P<>a)",
            "(?<=<tag>)x",
            "(?<!<tag>)x",
            "[[:nope:]]",
        ] {
            assert!(Regex::new(pattern).is_err(), "{pattern} should not compile");
        }
        let deep = format!(
            "{}a{}",
            "(".repeat(MAX_DEPTH + 1),
            ")".repeat(MAX_DEPTH + 1)
        );
        assert!(
            Regex::new(&deep).is_err(),
            "excessive nesting must be rejected"
        );
    }
}
