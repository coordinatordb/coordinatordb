/*!
 * The collation iterator: ICU's `CollationIterator`, `UTF8CollationIterator`, and
 * `FCDUTF8CollationIterator` (`collationiterator.cpp`, `utf8collationiterator.cpp`), forward
 * only, which turn text into collation elements (CEs).
 *
 * The text is valid UTF-8: the collator replaces each maximal ill-formed subsequence with
 * U+FFFD first, as ICU's `U8_NEXT_OR_FFFD` reads it, and the CE32 of U+FFFD is ICU's
 * `FFFD_CE32` in every collation (a test checks it). Code points go one by one through
 * the collation trie; a special CE32 says how to get the CEs: from an expansion, a prefix
 * or contraction trie (with the discontiguous contractions of UCA S2.1), digits under
 * `kn`, Hangul jamo, or an implicit primary.
 *
 * [`Utf8`] reads the text as it is (ICU without `colNormalization`); [`FcdUtf8`] brings
 * each segment that is not in FCD form to NFD first (`kk`). ICU decides "might not be FCD"
 * with bit sets that are true for more code points than need it and then checks exactly;
 * here the check reads the exact FCD values, which gives the same segments.
 */

use crate::ce::{self, FALLBACK_CE32, NO_CE, NO_CE32, SPECIAL_CE32_LOW_BYTE};
use crate::data::CollationData;
use crate::norm::{HANGUL_BASE, JAMO_T_COUNT, JAMO_V_COUNT, Norm};
use crate::trie::uchars::{Match, State, UCharsTrie};
use crate::trie::utrie2::UTrie2;
use crate::view::U16s;

/** The code point argument of a CE32 that belongs to no code point (`U_SENTINEL`). */
const SENTINEL: u32 = u32::MAX;
/** The CEs a [`CeBuffer`] holds without the heap. */
const INLINE_CES: usize = 32;
/** The most digits one numeric CE sequence holds (`appendNumericSegmentCEs`). */
const MAX_NUMERIC_SEGMENT: usize = 254;

/**
 * Text a [`CollationIterator`] reads: code points, forward with their CE32s and both ways
 * without.
 */
pub(crate) trait Input {
    /**
     * `handleNextCE32`: the next code point and its CE32 in `trie`, or `None` at the end
     * of the text. The CE32 is [`FALLBACK_CE32`] when the base data has the code point.
     */
    fn next_ce32(&mut self, trie: &UTrie2) -> Option<(u32, u32)>;

    /** `nextCodePoint`: the next code point, or `None` at the end of the text. */
    fn next_code_point(&mut self) -> Option<u32>;

    /** `previousCodePoint`: the code point before the position, or `None` at the start. */
    fn previous_code_point(&mut self) -> Option<u32>;

    /** `forwardNumCodePoints`: skip up to `n` code points forward. */
    fn forward(&mut self, n: usize) {
        for _ in 0..n {
            if self.next_code_point().is_none() {
                break;
            }
        }
    }

    /** `backwardNumCodePoints`: go up to `n` code points back. */
    fn backward(&mut self, n: usize) {
        for _ in 0..n {
            if self.previous_code_point().is_none() {
                break;
            }
        }
    }
}

/** The code point at `s[i]` and its length in bytes; `s` is valid UTF-8. */
#[inline(always)]
fn decode(s: &[u8], i: usize) -> (u32, usize) {
    let b0 = u32::from(s[i]);
    let trail = |k: usize| u32::from(s[i + k]) & 0x3f;
    if b0 < 0x80 {
        (b0, 1)
    } else if b0 < 0xe0 {
        (((b0 & 0x1f) << 6) | trail(1), 2)
    } else if b0 < 0xf0 {
        (((b0 & 0xf) << 12) | (trail(1) << 6) | trail(2), 3)
    } else {
        (
            ((b0 & 7) << 18) | (trail(1) << 12) | (trail(2) << 6) | trail(3),
            4,
        )
    }
}

/** The code point that ends before `s[i]` and its length in bytes; `s` is valid UTF-8. */
#[inline(always)]
fn decode_before(s: &[u8], i: usize) -> (u32, usize) {
    let mut start = i - 1;
    while s[start] & 0xc0 == 0x80 {
        start -= 1;
    }
    decode(s, start)
}

/**
 * The CE32 of the code point at `s[i]` and the code point, with its length: the trie
 * lookups of `UTRIE2_U8_NEXT32`, by the UTF-8 length.
 */
#[inline(always)]
fn ce32_at(trie: &UTrie2, s: &[u8], i: usize) -> (u32, u32, usize) {
    let b0 = s[i];
    if b0 < 0x80 {
        (u32::from(b0), trie.get_ascii(b0), 1)
    } else if b0 < 0xe0 {
        let t1 = s[i + 1] & 0x3f;
        (
            (u32::from(b0 & 0x1f) << 6) | u32::from(t1),
            trie.get_two_byte(b0, t1),
            2,
        )
    } else {
        let (c, n) = decode(s, i);
        (
            c,
            if n == 3 {
                trie.get_bmp(c)
            } else {
                trie.get_supplementary(c)
            },
            n,
        )
    }
}

/** UTF-8 text read as it is: `UTF8CollationIterator`. */
#[derive(Debug)]
pub(crate) struct Utf8<'a> {
    s: &'a [u8],
    pos: usize,
}

impl<'a> Utf8<'a> {
    /** The valid UTF-8 text `s`, from its start. */
    pub(crate) fn new(s: &'a [u8]) -> Utf8<'a> {
        Utf8 { s, pos: 0 }
    }
}

impl Input for Utf8<'_> {
    #[inline(always)]
    fn next_ce32(&mut self, trie: &UTrie2) -> Option<(u32, u32)> {
        if self.pos == self.s.len() {
            return None;
        }
        let (c, ce32, n) = ce32_at(trie, self.s, self.pos);
        self.pos += n;
        Some((c, ce32))
    }

    #[inline]
    fn next_code_point(&mut self) -> Option<u32> {
        if self.pos == self.s.len() {
            return None;
        }
        let (c, n) = decode(self.s, self.pos);
        self.pos += n;
        Some(c)
    }

    #[inline]
    fn previous_code_point(&mut self) -> Option<u32> {
        if self.pos == 0 {
            return None;
        }
        let (c, n) = decode_before(self.s, self.pos);
        self.pos -= n;
        Some(c)
    }
}

/** Where an [`FcdUtf8`] reads. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FcdState {
    /** The text from `pos` on still needs the FCD check; `[start, pos)` passed it. */
    CheckFwd,
    /** The text before `pos` still needs the FCD check; `[pos, limit)` passed it. */
    CheckBwd,
    /** In the FCD text `[start, limit)`. */
    InFcdSegment,
    /** In `normalized`, the NFD of the text `[start, limit)`; `pos` indexes it. */
    InNormalized,
}

/**
 * UTF-8 text with each segment that is not in FCD form brought to NFD as it is reached:
 * `FCDUTF8CollationIterator`.
 */
#[derive(Debug)]
pub(crate) struct FcdUtf8<'a> {
    s: &'a [u8],
    norm: &'static Norm,
    state: FcdState,
    pos: usize,
    start: usize,
    limit: usize,
    /** The NFD of the text segment `[start, limit)` in [`FcdState::InNormalized`]. */
    normalized: Vec<u32>,
    /** The code points of a segment being checked, to normalize. */
    segment: Vec<u32>,
}

/** `CollationFCD::maybeTibetanCompositeVowel`: U+0F73, U+0F75, U+0F81, and some more. */
#[inline]
fn maybe_tibetan_composite_vowel(c: u32) -> bool {
    c & 0x1f_ff01 == 0xf01
}

/** `CollationFCD::isFCD16OfTibetanCompositeVowel`: the FCD values of U+0F73, U+0F75, U+0F81. */
#[inline]
fn is_fcd16_of_tibetan_composite_vowel(fcd16: u16) -> bool {
    fcd16 == 0x8182 || fcd16 == 0x8184
}

impl<'a> FcdUtf8<'a> {
    /** The valid UTF-8 text `s`, from its start, with the NFC data `norm`. */
    pub(crate) fn new(s: &'a [u8], norm: &'static Norm) -> FcdUtf8<'a> {
        FcdUtf8 {
            s,
            norm,
            state: FcdState::CheckFwd,
            pos: 0,
            start: 0,
            limit: 0,
            normalized: Vec::new(),
            segment: Vec::new(),
        }
    }

    /** Whether `c` has a trail ccc (`CollationFCD::hasTccc`, exactly). */
    #[inline]
    fn has_tccc(&self, c: u32) -> bool {
        self.norm.fcd16(c) & 0xff != 0
    }

    /** Whether `c` has a lead ccc (`CollationFCD::hasLccc`, exactly). */
    #[inline]
    fn has_lccc(&self, c: u32) -> bool {
        self.norm.fcd16(c) > 0xff
    }

    /** `nextHasLccc`: whether the code point at `pos` has a lead ccc; `pos` is not the end. */
    #[inline]
    fn next_has_lccc(&self) -> bool {
        // The first code point with a lead ccc is U+0300 (CC 80 in UTF-8); U+4000..U+DFFF
        // but U+Axxx (lead bytes E4..ED but EA) have none.
        let b = self.s[self.pos];
        if b < 0xcc || ((0xe4..=0xed).contains(&b) && b != 0xea) {
            return false;
        }
        self.has_lccc(decode(self.s, self.pos).0)
    }

    /** `previousHasTccc`: whether the code point before `pos` has a trail ccc; `pos` is not 0. */
    #[inline]
    fn previous_has_tccc(&self) -> bool {
        if self.s[self.pos - 1] < 0x80 {
            return false;
        }
        self.has_tccc(decode_before(self.s, self.pos).0)
    }

    /** `switchToForward`: go on forward at the end of a segment, or after reading backward. */
    fn switch_to_forward(&mut self) {
        match self.state {
            FcdState::CheckBwd => {
                // Turn around from checking backward.
                self.start = self.pos;
                self.state = if self.pos == self.limit {
                    FcdState::CheckFwd
                } else {
                    FcdState::InFcdSegment
                };
            }
            // The FCD segment goes on forward.
            FcdState::InFcdSegment => self.state = FcdState::CheckFwd,
            FcdState::InNormalized => {
                // Check forward from the end of the normalized text.
                self.start = self.limit;
                self.pos = self.limit;
                self.state = FcdState::CheckFwd;
            }
            FcdState::CheckFwd => unreachable!("switch_to_forward while checking forward"),
        }
    }

    /** `switchToBackward`: go on backward at the start of a segment, or after reading forward. */
    fn switch_to_backward(&mut self) {
        match self.state {
            FcdState::CheckFwd => {
                // Turn around from checking forward.
                self.limit = self.pos;
                self.state = if self.pos == self.start {
                    FcdState::CheckBwd
                } else {
                    FcdState::InFcdSegment
                };
            }
            // The FCD segment goes on backward.
            FcdState::InFcdSegment => self.state = FcdState::CheckBwd,
            FcdState::InNormalized => {
                // Check backward from the start of the normalized text.
                self.limit = self.start;
                self.pos = self.start;
                self.state = FcdState::CheckBwd;
            }
            FcdState::CheckBwd => unreachable!("switch_to_backward while checking backward"),
        }
    }

    /**
     * `nextSegment`: from `pos`, at a code point that might not be FCD with the next one,
     * read up to the next FCD boundary: an FCD segment to read as it is, or one to bring
     * to NFD.
     */
    fn next_segment(&mut self) {
        let segment_start = self.pos;
        self.segment.clear();
        let mut prev_cc = 0u8;
        loop {
            let cp_start = self.pos;
            let (c, n) = decode(self.s, self.pos);
            self.pos += n;
            let fcd16 = self.norm.fcd16(c);
            let lead_cc = (fcd16 >> 8) as u8;
            if lead_cc == 0 && cp_start != segment_start {
                // An FCD boundary before this code point.
                self.pos = cp_start;
                break;
            }
            self.segment.push(c);
            if lead_cc != 0 && (prev_cc > lead_cc || is_fcd16_of_tibetan_composite_vowel(fcd16)) {
                // Not FCD: find the next FCD boundary and normalize up to it.
                while self.pos != self.s.len() {
                    let cp_start = self.pos;
                    let (c, n) = decode(self.s, self.pos);
                    self.pos += n;
                    if self.norm.fcd16(c) <= 0xff {
                        self.pos = cp_start;
                        break;
                    }
                    self.segment.push(c);
                }
                self.norm.decompose(&self.segment, &mut self.normalized);
                self.start = segment_start;
                self.limit = self.pos;
                self.state = FcdState::InNormalized;
                self.pos = 0;
                return;
            }
            prev_cc = fcd16 as u8;
            if self.pos == self.s.len() || prev_cc == 0 {
                // An FCD boundary after the last code point.
                break;
            }
        }
        self.limit = self.pos;
        self.pos = segment_start;
        self.state = FcdState::InFcdSegment;
    }

    /**
     * `previousSegment`: [`FcdUtf8::next_segment`] backward, from the code point before
     * `pos`.
     */
    fn previous_segment(&mut self) {
        let segment_limit = self.pos;
        self.segment.clear();
        let mut next_cc = 0u8;
        loop {
            let cp_limit = self.pos;
            let (c, n) = decode_before(self.s, self.pos);
            self.pos -= n;
            let mut fcd16 = self.norm.fcd16(c);
            let trail_cc = fcd16 as u8;
            if trail_cc == 0 && cp_limit != segment_limit {
                // An FCD boundary after this code point.
                self.pos = cp_limit;
                break;
            }
            self.segment.push(c);
            if trail_cc != 0
                && ((next_cc != 0 && trail_cc > next_cc)
                    || is_fcd16_of_tibetan_composite_vowel(fcd16))
            {
                // Not FCD: find the previous FCD boundary and normalize from it.
                while fcd16 > 0xff && self.pos != 0 {
                    let cp_limit = self.pos;
                    let (c, n) = decode_before(self.s, self.pos);
                    self.pos -= n;
                    fcd16 = self.norm.fcd16(c);
                    if fcd16 == 0 {
                        self.pos = cp_limit;
                        break;
                    }
                    self.segment.push(c);
                }
                self.segment.reverse();
                self.norm.decompose(&self.segment, &mut self.normalized);
                self.limit = segment_limit;
                self.start = self.pos;
                self.state = FcdState::InNormalized;
                self.pos = self.normalized.len();
                return;
            }
            next_cc = (fcd16 >> 8) as u8;
            if self.pos == 0 || next_cc == 0 {
                // An FCD boundary before the following code point.
                break;
            }
        }
        self.start = self.pos;
        self.pos = segment_limit;
        self.state = FcdState::InFcdSegment;
    }
}

impl Input for FcdUtf8<'_> {
    fn next_ce32(&mut self, trie: &UTrie2) -> Option<(u32, u32)> {
        loop {
            match self.state {
                FcdState::CheckFwd => {
                    if self.pos == self.s.len() {
                        return None;
                    }
                    let (c, ce32, n) = ce32_at(trie, self.s, self.pos);
                    self.pos += n;
                    // A code point with a trail ccc before one with a lead ccc, or a Tibetan
                    // composite vowel, might not be FCD: check its segment.
                    if n == 1
                        || !self.has_tccc(c)
                        || !((n == 3 && maybe_tibetan_composite_vowel(c))
                            || (self.pos != self.s.len() && self.next_has_lccc()))
                    {
                        return Some((c, ce32));
                    }
                    self.pos -= n;
                    self.next_segment();
                }
                FcdState::InFcdSegment if self.pos != self.limit => {
                    let (c, ce32, n) = ce32_at(trie, self.s, self.pos);
                    self.pos += n;
                    return Some((c, ce32));
                }
                FcdState::InNormalized if self.pos != self.normalized.len() => {
                    let c = self.normalized[self.pos];
                    self.pos += 1;
                    return Some((c, trie.get(c)));
                }
                _ => self.switch_to_forward(),
            }
        }
    }

    fn next_code_point(&mut self) -> Option<u32> {
        loop {
            match self.state {
                FcdState::CheckFwd => {
                    if self.pos == self.s.len() {
                        return None;
                    }
                    let (c, n) = decode(self.s, self.pos);
                    self.pos += n;
                    if n == 1
                        || !self.has_tccc(c)
                        || !(maybe_tibetan_composite_vowel(c)
                            || (self.pos != self.s.len() && self.next_has_lccc()))
                    {
                        return Some(c);
                    }
                    self.pos -= n;
                    self.next_segment();
                }
                FcdState::InFcdSegment if self.pos != self.limit => {
                    let (c, n) = decode(self.s, self.pos);
                    self.pos += n;
                    return Some(c);
                }
                FcdState::InNormalized if self.pos != self.normalized.len() => {
                    let c = self.normalized[self.pos];
                    self.pos += 1;
                    return Some(c);
                }
                _ => self.switch_to_forward(),
            }
        }
    }

    fn previous_code_point(&mut self) -> Option<u32> {
        loop {
            match self.state {
                FcdState::CheckBwd => {
                    if self.pos == 0 {
                        return None;
                    }
                    let (c, n) = decode_before(self.s, self.pos);
                    self.pos -= n;
                    if n == 1
                        || !self.has_lccc(c)
                        || !(maybe_tibetan_composite_vowel(c)
                            || (self.pos != 0 && self.previous_has_tccc()))
                    {
                        return Some(c);
                    }
                    self.pos += n;
                    self.previous_segment();
                }
                FcdState::InFcdSegment if self.pos != self.start => {
                    let (c, n) = decode_before(self.s, self.pos);
                    self.pos -= n;
                    return Some(c);
                }
                FcdState::InNormalized if self.pos != 0 => {
                    self.pos -= 1;
                    return Some(self.normalized[self.pos]);
                }
                _ => self.switch_to_backward(),
            }
        }
    }
}

/**
 * The CEs of the code point being read: a few inline, more on the heap
 * (`CollationIterator::CEBuffer`).
 */
#[derive(Debug)]
struct CeBuffer {
    inline: [u64; INLINE_CES],
    more: Vec<u64>,
    length: usize,
}

impl CeBuffer {
    #[inline(always)]
    fn push(&mut self, ce: u64) {
        if self.length < INLINE_CES {
            self.inline[self.length] = ce;
        } else {
            self.more.push(ce);
        }
        self.length += 1;
    }

    #[inline(always)]
    fn get(&self, i: usize) -> u64 {
        if i < INLINE_CES {
            self.inline[i]
        } else {
            self.more[i - INLINE_CES]
        }
    }

    #[inline(always)]
    fn clear(&mut self) {
        self.length = 0;
        self.more.clear();
    }
}

/**
 * The combining marks a discontiguous contraction skipped (`SkippedState`): they are read
 * again after the contraction, from here.
 */
#[derive(Debug, Default)]
struct SkippedState {
    /** The marks skipped by the last discontiguous contraction, to read from `pos`. */
    old: Vec<u32>,
    /** The marks skipped by the current one. */
    new: Vec<u32>,
    /** The index in `old`, or past it the number of code points read beyond it. */
    pos: usize,
    /** The length of `new` at the last match. */
    skip_length_at_match: usize,
    /** The trie state before the code point being matched. */
    state: State,
}

impl SkippedState {
    fn clear(&mut self) {
        self.old.clear();
        self.pos = 0;
    }

    fn is_empty(&self) -> bool {
        self.old.is_empty()
    }

    fn has_next(&self) -> bool {
        self.pos < self.old.len()
    }

    fn next(&mut self) -> u32 {
        let c = self.old[self.pos];
        self.pos += 1;
        c
    }

    /** `incBeyond`: one more code point read beyond the old marks. */
    fn inc_beyond(&mut self) {
        self.pos += 1;
    }

    /**
     * `backwardNumCodePoints`: go `n` code points back in the old marks; the number of
     * them read beyond the marks, to go back in the text.
     */
    fn backward_num_code_points(&mut self, n: usize) -> usize {
        let length = self.old.len();
        let beyond = self.pos.saturating_sub(length);
        if beyond > 0 {
            if beyond >= n {
                // Not back far enough to read the old marks again.
                self.pos -= n;
                n
            } else {
                // Back out of every code point beyond the marks and into them.
                self.pos = length.saturating_sub(n - beyond);
                beyond
            }
        } else {
            self.pos = self.pos.saturating_sub(n);
            0
        }
    }

    fn set_first_skipped(&mut self, c: u32) {
        self.skip_length_at_match = 0;
        self.new.clear();
        self.new.push(c);
    }

    fn skip(&mut self, c: u32) {
        self.new.push(c);
    }

    fn record_match(&mut self) {
        self.skip_length_at_match = self.new.len();
    }

    /** `replaceMatch`: the marks skipped up to the match replace the ones read. */
    fn replace_match(&mut self) {
        let consumed = self.pos.min(self.old.len());
        self.old.splice(
            ..consumed,
            self.new[..self.skip_length_at_match].iter().copied(),
        );
        self.pos = 0;
    }
}

/**
 * The collation iterator over the text `I` with the collation data `data`: the CEs of the
 * text, one by one, through [`CollationIterator::next_ce`].
 */
#[derive(Debug)]
pub(crate) struct CollationIterator<I: Input> {
    input: I,
    data: &'static CollationData,
    /** Whether digits sort by their numeric value (`kn`). */
    numeric: bool,
    ces: CeBuffer,
    ces_index: usize,
    skipped: SkippedState,
}

/** `readCE32`: the two units at `i` of `contexts` as a CE32. */
#[inline]
fn read_ce32(contexts: U16s, i: usize) -> u32 {
    (u32::from(contexts.get(i)) << 16) | u32::from(contexts.get(i + 1))
}

impl<I: Input> CollationIterator<I> {
    /** The iterator over `input` with `data`, digits by value when `numeric`. */
    pub(crate) fn new(
        data: &'static CollationData,
        numeric: bool,
        input: I,
    ) -> CollationIterator<I> {
        CollationIterator {
            input,
            data,
            numeric,
            ces: CeBuffer {
                inline: [0; INLINE_CES],
                more: Vec::new(),
                length: 0,
            },
            ces_index: 0,
            skipped: SkippedState::default(),
        }
    }

    /** The base data of `data`, or `data` for the root. */
    #[inline]
    fn base(&self) -> &'static CollationData {
        self.data.base.unwrap_or(self.data)
    }

    /**
     * `nextCE`: the next CE of the text; [`NO_CE`] at its end, and every time after.
     *
     * # Examples
     *
     * ```ignore
     * let mut it = CollationIterator::new(data, false, Utf8::new(b"ab"));
     * while it.next_ce() != NO_CE {}
     * ```
     */
    #[inline]
    pub(crate) fn next_ce(&mut self) -> u64 {
        if self.ces_index < self.ces.length {
            let ce = self.ces.get(self.ces_index);
            self.ces_index += 1;
            return ce;
        }
        // The buffered CEs are all read: no CE before the next one is needed again.
        self.ces.clear();
        self.ces_index = 0;
        let Some((c, mut ce32)) = self.input.next_ce32(&self.data.trie) else {
            return NO_CE;
        };
        let mut t = ce32 & 0xff;
        if t < SPECIAL_CE32_LOW_BYTE {
            return ce::from_simple(ce32);
        }
        let d = if t == SPECIAL_CE32_LOW_BYTE {
            let d = self.base();
            ce32 = d.ce32(c);
            t = ce32 & 0xff;
            if t < SPECIAL_CE32_LOW_BYTE {
                return ce::from_simple(ce32);
            }
            d
        } else {
            self.data
        };
        if t == ce::LONG_PRIMARY_CE32_LOW_BYTE {
            return ce::from_long_primary(ce32);
        }
        self.append_ces_from_ce32(d, c, ce32);
        self.ces_index = 1;
        self.ces.get(0)
    }

    /**
     * `appendCEsFromCE32`: append the CEs of the code point `c` (or [`SENTINEL`]) with the
     * CE32 `ce32` from `d`, reading on in the text for a contraction or digits; at least
     * one CE.
     */
    fn append_ces_from_ce32(&mut self, d: &'static CollationData, mut c: u32, mut ce32: u32) {
        while ce::is_special(ce32) {
            match ce::tag(ce32) {
                ce::LONG_PRIMARY_TAG => return self.ces.push(ce::from_long_primary(ce32)),
                ce::LONG_SECONDARY_TAG => return self.ces.push(ce::from_long_secondary(ce32)),
                ce::LATIN_EXPANSION_TAG => {
                    self.ces.push(ce::latin_ce0(ce32));
                    return self.ces.push(ce::latin_ce1(ce32));
                }
                ce::EXPANSION32_TAG => {
                    let at = ce::index(ce32);
                    // ICU appends at least one CE.
                    for i in 0..ce::length(ce32).max(1) {
                        self.ces.push(ce::from_ce32(d.ce32s.get(at + i)));
                    }
                    return;
                }
                ce::EXPANSION_TAG => {
                    let at = ce::index(ce32);
                    for i in 0..ce::length(ce32).max(1) {
                        self.ces.push(d.ces.get(at + i));
                    }
                    return;
                }
                ce::PREFIX_TAG => {
                    self.input.backward(1);
                    ce32 = self.ce32_from_prefix(d, ce32);
                    self.input.forward(1);
                }
                ce::CONTRACTION_TAG => {
                    let at = ce::index(ce32);
                    // The CE32 when no suffix matches.
                    let default_ce32 = read_ce32(d.contexts, at);
                    let Some(next) = self.next_skipped_code_point() else {
                        ce32 = default_ce32;
                        continue;
                    };
                    if ce32 & ce::CONTRACT_NEXT_CCC != 0
                        && !(next >= 0x300 && d.norm.fcd16(next) > 0xff)
                    {
                        // Every suffix starts with a lead ccc, and the next code point has none.
                        self.backward_num_skipped(1);
                        ce32 = default_ce32;
                        continue;
                    }
                    ce32 = self.next_ce32_from_contraction(d, ce32, at + 2, default_ce32, next);
                    if ce32 == NO_CE32 {
                        // A discontiguous contraction appended its CEs and the skipped marks'.
                        return;
                    }
                }
                ce::DIGIT_TAG => {
                    if self.numeric {
                        return self.append_numeric_ces(ce32);
                    }
                    ce32 = d.ce32s.get(ce::index(ce32));
                }
                // The text has a length, so U+0000 is a character, not its end.
                ce::U0000_TAG => ce32 = d.ce32s.get(0),
                ce::HANGUL_TAG => {
                    let jamo = d.jamo_ce32s;
                    let s = c.wrapping_sub(HANGUL_BASE);
                    let t = s % JAMO_T_COUNT;
                    let lv = s / JAMO_T_COUNT;
                    let (l, v) = ((lv / JAMO_V_COUNT) as usize, (lv % JAMO_V_COUNT) as usize);
                    if ce32 & ce::HANGUL_NO_SPECIAL_JAMO != 0 {
                        // No jamo CE32 is special.
                        self.ces.push(ce::from_ce32(jamo.get(l)));
                        self.ces.push(ce::from_ce32(jamo.get(19 + v)));
                        if t != 0 {
                            self.ces.push(ce::from_ce32(jamo.get(39 + t as usize)));
                        }
                        return;
                    }
                    self.append_ces_from_ce32(d, SENTINEL, jamo.get(l));
                    self.append_ces_from_ce32(d, SENTINEL, jamo.get(19 + v));
                    if t == 0 {
                        return;
                    }
                    // 39 = 19 L jamo + 21 V jamo - 1, as T jamo 0 is none.
                    ce32 = jamo.get(39 + t as usize);
                    c = SENTINEL;
                }
                ce::OFFSET_TAG => return self.ces.push(d.ce_from_offset_ce32(c, ce32)),
                ce::IMPLICIT_TAG => {
                    if (0xd800..0xe000).contains(&c) {
                        // UTF-8 has no surrogates: they sort as U+FFFD.
                        ce32 = ce::FFFD_CE32;
                    } else {
                        return self.ces.push(ce::from_primary(ce::unassigned_primary(c)));
                    }
                }
                // The fallback tag, reserved tag 3, the builder data tag 7, and the lead
                // surrogate tag 13 are not in the CE32s a code point reads (a test checks
                // it); ICU fails on them. A completely ignorable CE keeps the key whole.
                tag => {
                    debug_assert!(false, "a CE32 with tag {tag} in the runtime data");
                    return self.ces.push(0);
                }
            }
        }
        self.ces.push(ce::from_simple(ce32));
    }

    /**
     * `getCE32FromPrefix`: the CE32 of the code point before the position, by the longest
     * prefix before it in the prefix trie of `ce32` in `d`.
     */
    fn ce32_from_prefix(&mut self, d: &'static CollationData, ce32: u32) -> u32 {
        let at = ce::index(ce32);
        // The CE32 when no prefix matches.
        let mut ce32 = read_ce32(d.contexts, at);
        let mut prefixes = UCharsTrie::new(d.contexts.from(at + 2));
        // The code points read before the code point.
        let mut look_behind = 0;
        while let Some(c) = self.input.previous_code_point() {
            look_behind += 1;
            let m = prefixes.next_for_code_point(c);
            if m.has_value() {
                ce32 = prefixes.value();
            }
            if !m.has_next() {
                break;
            }
        }
        self.input.forward(look_behind);
        ce32
    }

    /** `nextSkippedCodePoint`: the next skipped mark to read again, else of the text. */
    #[inline]
    fn next_skipped_code_point(&mut self) -> Option<u32> {
        if self.skipped.has_next() {
            return Some(self.skipped.next());
        }
        let c = self.input.next_code_point();
        if c.is_some() && !self.skipped.is_empty() {
            self.skipped.inc_beyond();
        }
        c
    }

    /** `backwardNumSkipped`: go `n` code points back, in the skipped marks and the text. */
    fn backward_num_skipped(&mut self, n: usize) {
        let n = if self.skipped.is_empty() {
            n
        } else {
            self.skipped.backward_num_code_points(n)
        };
        self.input.backward(n);
    }

    /**
     * `nextCE32FromContraction`: the CE32 of the longest contraction of the code point
     * with the contraction CE32 `contraction_ce32` from `d`, whose suffix trie is at `at`
     * of the contexts and whose CE32 without a suffix is `ce32`; `c` is the next code
     * point. [`NO_CE32`] when a discontiguous contraction appended the CEs.
     */
    fn next_ce32_from_contraction(
        &mut self,
        d: &'static CollationData,
        contraction_ce32: u32,
        at: usize,
        mut ce32: u32,
        mut c: u32,
    ) -> u32 {
        // The code points read beyond the original one, for discontiguous contractions.
        let mut look_ahead = 1;
        // The code points read since the last match (only c so far).
        let mut since_match = 1;
        // Only skipped marks being read again need the trie state before a mismatch.
        let mut suffixes = UCharsTrie::new(d.contexts.from(at));
        if !self.skipped.is_empty() {
            self.skipped.state = suffixes.save_state();
        }
        let mut m = suffixes.first_for_code_point(c);
        loop {
            if m.has_value() {
                ce32 = suffixes.value();
                if !m.has_next() {
                    return ce32;
                }
                let Some(next) = self.next_skipped_code_point() else {
                    return ce32;
                };
                c = next;
                if !self.skipped.is_empty() {
                    self.skipped.state = suffixes.save_state();
                }
                since_match = 1;
            } else {
                let next = if m == Match::Mismatch {
                    None
                } else {
                    self.next_skipped_code_point()
                };
                let Some(next) = next else {
                    // No match for c, or a partial match at the end of the text. A
                    // discontiguous contraction extends a match, so there must be one.
                    if contraction_ce32 & ce::CONTRACT_TRAILING_CCC != 0
                        && (contraction_ce32 & ce::CONTRACT_SINGLE_CP_NO_MATCH == 0
                            || since_match < look_ahead)
                    {
                        // UCA S2.1.1 only takes the non-starters right after a match.
                        if since_match > 1 {
                            // Return to the state after the last match, before c.
                            self.backward_num_skipped(since_match);
                            if let Some(next) = self.next_skipped_code_point() {
                                c = next;
                            }
                            look_ahead -= since_match - 1;
                            since_match = 1;
                        }
                        if d.norm.fcd16(c) > 0xff {
                            return self.next_ce32_from_discontiguous_contraction(
                                d,
                                &mut suffixes,
                                ce32,
                                look_ahead,
                                c,
                            );
                        }
                    }
                    break;
                };
                // A partial match (no value): a mark here might be skipped later.
                c = next;
                since_match += 1;
            }
            look_ahead += 1;
            m = suffixes.next_for_code_point(c);
        }
        self.backward_num_skipped(since_match);
        ce32
    }

    /**
     * `nextCE32FromDiscontiguousContraction`: UCA S2.1.1 to S2.1.3, matching the
     * non-starters after the match `ce32` that `c` (with a lead ccc) does not continue,
     * when they are not blocked from it. `suffixes` is at the state of the match.
     */
    fn next_ce32_from_discontiguous_contraction(
        &mut self,
        d: &'static CollationData,
        suffixes: &mut UCharsTrie,
        mut ce32: u32,
        mut look_ahead: usize,
        mut c: u32,
    ) -> u32 {
        let mut fcd16 = d.norm.fcd16(c);
        let Some(next) = self.next_skipped_code_point() else {
            // No more text.
            self.backward_num_skipped(1);
            return ce32;
        };
        look_ahead += 1;
        let mut prev_cc = fcd16 as u8;
        fcd16 = d.norm.fcd16(next);
        if fcd16 <= 0xff {
            // The code point after c is a starter: S2.1.1 processes non-starters only.
            self.backward_num_skipped(2);
            return ce32;
        }

        // (look_ahead - 2) code points matched, c did not, next is to try: return to the
        // state before the mismatch.
        if self.skipped.is_empty() {
            suffixes.reset();
            if look_ahead > 2 {
                // Replay the partial match.
                self.input.backward(look_ahead);
                if let Some(first) = self.input.next_code_point() {
                    suffixes.first_for_code_point(first);
                }
                for _ in 3..look_ahead {
                    if let Some(cp) = self.input.next_code_point() {
                        suffixes.next_for_code_point(cp);
                    }
                }
                // Skip c, which did not match, and next, which is tried now.
                self.input.forward(2);
            }
            self.skipped.state = suffixes.save_state();
        } else {
            // The trie state before the failed match of c.
            suffixes.reset_to_state(self.skipped.state);
        }

        self.skipped.set_first_skipped(c);
        // The code points read since the last match: c and next.
        let mut since_match = 2;
        c = next;
        loop {
            // S2.1.2: if c is not blocked from the match, try the match + c.
            let m = if prev_cc < (fcd16 >> 8) as u8 {
                Some(suffixes.next_for_code_point(c))
            } else {
                None
            };
            if let Some(m) = m
                && m.has_value()
            {
                // S2.1.3: the match + c is the new match, and c is removed. prev_cc stays.
                ce32 = suffixes.value();
                since_match = 0;
                self.skipped.record_match();
                if !m.has_next() {
                    break;
                }
                self.skipped.state = suffixes.save_state();
            } else {
                // No match with c: skip it.
                self.skipped.skip(c);
                suffixes.reset_to_state(self.skipped.state);
                prev_cc = fcd16 as u8;
            }
            let Some(next) = self.next_skipped_code_point() else {
                break;
            };
            c = next;
            since_match += 1;
            fcd16 = d.norm.fcd16(c);
            if fcd16 <= 0xff {
                // A starter: S2.1.1 processes non-starters only.
                break;
            }
        }
        self.backward_num_skipped(since_match);
        let is_top_discontiguous = self.skipped.is_empty();
        self.skipped.replace_match();
        if is_top_discontiguous && !self.skipped.is_empty() {
            // A match after skipping marks, not inside another discontiguous contraction:
            // the CEs of the contraction, then of the skipped marks, from the collation's
            // data with fallback (not from d, where the contraction is).
            let mut d = d;
            c = SENTINEL;
            loop {
                self.append_ces_from_ce32(d, c, ce32);
                // A nested discontiguous contraction replaces the marks it read with the
                // ones it skipped, and reads them from the start.
                if !self.skipped.has_next() {
                    break;
                }
                c = self.skipped.next();
                ce32 = self.data.ce32(c);
                if ce32 == FALLBACK_CE32 {
                    d = self.base();
                    ce32 = d.ce32(c);
                } else {
                    d = self.data;
                }
            }
            self.skipped.clear();
            ce32 = NO_CE32;
        }
        ce32
    }

    /**
     * `appendNumericCEs`: the CEs of the run of digits from the one with the CE32 `ce32`
     * on, by numeric value: leading zeros dropped, in segments of at most 254 digits.
     */
    fn append_numeric_ces(&mut self, mut ce32: u32) {
        let mut digits = [0u8; MAX_NUMERIC_SEGMENT];
        let mut length = 0;
        // Leading zeros of a segment are dropped, but a segment of zeros alone is one 0.
        let mut zero = false;
        loop {
            let digit = ce::digit(ce32);
            if length == 0 && digit == 0 {
                zero = true;
            } else {
                digits[length] = digit;
                length += 1;
                if length == MAX_NUMERIC_SEGMENT {
                    self.append_numeric_segment_ces(&digits);
                    length = 0;
                    zero = false;
                }
            }
            let Some(c) = self.input.next_code_point() else {
                break;
            };
            ce32 = self.data.ce32(c);
            if ce32 == FALLBACK_CE32 {
                ce32 = self.base().ce32(c);
            }
            if !ce::has_tag(ce32, ce::DIGIT_TAG) {
                self.input.backward(1);
                break;
            }
        }
        if length > 0 {
            self.append_numeric_segment_ces(&digits[..length]);
        } else if zero {
            self.append_numeric_segment_ces(&[0]);
        }
    }

    /**
     * `appendNumericSegmentCEs`: the CEs of 1 to 254 digits without leading zeros (or one
     * 0), whose primaries sort by value under the numeric primary lead byte.
     */
    fn append_numeric_segment_ces(&mut self, digits: &[u8]) {
        let numeric_primary = self.data.numeric_primary;
        let mut length = digits.len();
        // The second primary byte: 2..75 for small numbers in two-byte primaries, 76..115
        // for medium ones in three bytes, 116..131 for large ones in four bytes, 132..255
        // for very large ones with 4..127 digit pairs. Digits are not compressible, so
        // bytes 2..255 are all used.
        if length <= 7 {
            let mut value = digits.iter().fold(0u32, |v, &d| v * 10 + u32::from(d));
            let mut first_byte = 2;
            let mut num_bytes = 74;
            if value < num_bytes {
                // 0..73, as for days and months.
                return self.ces.push(ce::from_primary(
                    numeric_primary | ((first_byte + value) << 16),
                ));
            }
            value -= num_bytes;
            first_byte += num_bytes;
            num_bytes = 40;
            if value < num_bytes * 254 {
                // 74..10233, as for years.
                let p =
                    numeric_primary | ((first_byte + value / 254) << 16) | ((2 + value % 254) << 8);
                return self.ces.push(ce::from_primary(p));
            }
            value -= num_bytes * 254;
            first_byte += num_bytes;
            num_bytes = 16;
            if value < num_bytes * 254 * 254 {
                // 10234..1042489.
                let mut p = numeric_primary | (2 + value % 254);
                value /= 254;
                p |= (2 + value % 254) << 8;
                value /= 254;
                p |= (first_byte + value % 254) << 16;
                return self.ces.push(ce::from_primary(p));
            }
        }
        // The second byte 132..255 is the number of digit pairs (4..127); then the pairs,
        // without trailing 00 pairs, the last one less 1.
        let num_pairs = (length as u32).div_ceil(2);
        let mut primary = numeric_primary | ((132 - 4 + num_pairs) << 16);
        while digits[length - 1] == 0 && digits[length - 2] == 0 {
            length -= 2;
        }
        // An odd number of digits starts with half a pair.
        let (mut pair, mut pos) = if length & 1 == 1 {
            (u32::from(digits[0]), 1)
        } else {
            (u32::from(digits[0]) * 10 + u32::from(digits[1]), 2)
        };
        pair = 11 + 2 * pair;
        let mut shift = 8;
        while pos < length {
            if shift == 0 {
                // Every three pairs fill a four-byte primary; the next starts again with the
                // numeric lead byte.
                primary |= pair;
                self.ces.push(ce::from_primary(primary));
                primary = numeric_primary;
                shift = 16;
            } else {
                primary |= pair << shift;
                shift -= 8;
            }
            pair = 11 + 2 * (u32::from(digits[pos]) * 10 + u32::from(digits[pos + 1]));
            pos += 2;
        }
        primary |= (pair - 1) << shift;
        self.ces.push(ce::from_primary(primary));
    }
}
