/*!
 * The part of ICU's `Normalizer2Impl` (`normalizer2impl.h`, `normalizer2impl.cpp`) the
 * collation needs, over the NFC data `nfc.nrm` (format 5): the FCD values (lead and trail
 * canonical combining classes) of a code point, the canonical decomposition of a code
 * point, and NFD of a text segment.
 *
 * Every code point has a 16-bit `norm16` in the data's trie. Its ranges say what the code
 * point does: below `minYesNo` it does not decompose; up to `limitNoNo` its decomposition
 * is in the extra data; up to `minMaybeNo` it maps algorithmically (a code point delta);
 * from `MIN_NORMAL_MAYBE_YES` on it is a combining mark whose ccc is in its low bits.
 * Hangul syllables decompose algorithmically.
 */

use crate::trie::ucptrie::UCPTrie;
use crate::view::{U16s, u32_at};

/** `IX_NORM_TRIE_OFFSET` and so on: byte offsets of the parts. */
const IX_NORM_TRIE_OFFSET: usize = 0;
const IX_EXTRA_DATA_OFFSET: usize = 1;
const IX_SMALL_FCD_OFFSET: usize = 2;
/** `IX_MIN_DECOMP_NO_CP` and so on: code point and `norm16` thresholds. */
const IX_MIN_DECOMP_NO_CP: usize = 8;
const IX_MIN_COMP_NO_MAYBE_CP: usize = 9;
const IX_MIN_YES_NO: usize = 10;
const IX_LIMIT_NO_NO: usize = 12;
const IX_MIN_MAYBE_YES: usize = 13;
const IX_MIN_YES_NO_MAPPINGS_ONLY: usize = 14;
const IX_MIN_MAYBE_NO: usize = 20;
/** `IX_COUNT` of format 5. */
const IX_COUNT: usize = 22;

/** `MIN_NORMAL_MAYBE_YES`: the first `norm16` of a combining mark. */
const MIN_NORMAL_MAYBE_YES: u16 = 0xfc00;
/** `JAMO_VT`. */
const JAMO_VT: u16 = 0xfe00;
/** `INERT`: the `norm16` of a code point normalization leaves alone. */
const INERT: u16 = 1;
/** `HAS_COMP_BOUNDARY_AFTER`. */
const HAS_COMP_BOUNDARY_AFTER: u16 = 1;
/** `OFFSET_SHIFT`: a `norm16` is an extra data offset shifted left by 1. */
const OFFSET_SHIFT: u16 = 1;
/** `DELTA_TCCC_MASK`, `DELTA_TCCC_1`, `DELTA_SHIFT`, `MAX_DELTA`: algorithmic mappings. */
const DELTA_TCCC_MASK: u16 = 6;
const DELTA_TCCC_1: u16 = 2;
const DELTA_SHIFT: u16 = 3;
const MAX_DELTA: u16 = 0x40;
/** `MAPPING_HAS_CCC_LCCC_WORD`: the unit before the mapping holds its ccc and lccc. */
const MAPPING_HAS_CCC_LCCC_WORD: u16 = 0x80;
/** `MAPPING_LENGTH_MASK`. */
const MAPPING_LENGTH_MASK: u16 = 0x1f;

/** `Hangul`: the algorithmic decomposition of the Hangul syllables. */
pub(crate) const HANGUL_BASE: u32 = 0xac00;
const JAMO_L_BASE: u32 = 0x1100;
const JAMO_V_BASE: u32 = 0x1161;
const JAMO_T_BASE: u32 = 0x11a7;
pub(crate) const JAMO_T_COUNT: u32 = 28;
pub(crate) const JAMO_V_COUNT: u32 = 21;

/** The NFC data. */
#[derive(Debug)]
pub(crate) struct Norm {
    trie: UCPTrie,
    /** Mappings and compositions. */
    extra: U16s,
    /** One bit per 32 BMP code points, set when one of them may have FCD data. */
    small_fcd: &'static [u8],
    min_decomp_no_cp: u32,
    min_comp_no_maybe_cp: u32,
    min_yes_no: u16,
    min_yes_no_mappings_only: u16,
    limit_no_no: u16,
    center_no_no_delta: u16,
    min_maybe_no: u16,
    min_maybe_yes: u16,
}

impl Norm {
    /**
     * Read the NFC data `bytes`: `nfc.nrm` without its data header
     * (`LoadedNormalizer2Impl::load`).
     *
     * # Errors
     *
     * Fails when `bytes` has fewer indexes than format 5 or parts outside its bytes.
     */
    pub(crate) fn new(bytes: &'static [u8]) -> Result<Norm, String> {
        let ix = |i: usize| u32_at(bytes, 4 * i).ok_or("the NFC data is cut short");
        if (ix(IX_NORM_TRIE_OFFSET)? as usize) / 4 < IX_COUNT {
            return Err("the NFC data has fewer indexes than format 5".into());
        }
        let part = |i: usize| -> Result<&'static [u8], String> {
            let (start, end) = (ix(i)? as usize, ix(i + 1)? as usize);
            bytes
                .get(start..end)
                .ok_or_else(|| "a part of the NFC data lies past its end".to_string())
        };
        let (trie, _) = UCPTrie::new(part(IX_NORM_TRIE_OFFSET)?)?;
        let small_fcd = part(IX_SMALL_FCD_OFFSET)?;
        if small_fcd.len() < 0x100 {
            return Err("the NFC data has no small FCD table".into());
        }
        let threshold = |i: usize| ix(i).map(|v| v as u16);
        let min_maybe_no = threshold(IX_MIN_MAYBE_NO)?;
        Ok(Norm {
            trie,
            extra: U16s(part(IX_EXTRA_DATA_OFFSET)?),
            small_fcd: &small_fcd[..0x100],
            min_decomp_no_cp: ix(IX_MIN_DECOMP_NO_CP)?,
            min_comp_no_maybe_cp: ix(IX_MIN_COMP_NO_MAYBE_CP)?,
            min_yes_no: threshold(IX_MIN_YES_NO)?,
            min_yes_no_mappings_only: threshold(IX_MIN_YES_NO_MAPPINGS_ONLY)?,
            limit_no_no: threshold(IX_LIMIT_NO_NO)?,
            center_no_no_delta: (min_maybe_no >> DELTA_SHIFT) - MAX_DELTA - 1,
            min_maybe_no,
            min_maybe_yes: threshold(IX_MIN_MAYBE_YES)?,
        })
    }

    /** `getNorm16`: lead surrogates as code points are inert. */
    #[inline]
    fn norm16(&self, c: u32) -> u16 {
        if (0xd800..0xdc00).contains(&c) {
            INERT
        } else {
            self.trie.get(c)
        }
    }

    /** `getRawNorm16`. */
    #[inline]
    fn raw_norm16(&self, c: u32) -> u16 {
        self.trie.get(c)
    }

    /**
     * `getFCD16`: the lead ccc of `c`'s decomposition in bits 15..8, its trail ccc in
     * bits 7..0; 0 for a code point that is FCD-inert.
     */
    #[inline]
    pub(crate) fn fcd16(&self, c: u32) -> u16 {
        if c < self.min_decomp_no_cp {
            return 0;
        }
        if c <= 0xffff {
            // singleLeadMightHaveNonZeroFCD16
            let bits = self.small_fcd[(c >> 8) as usize];
            if bits == 0 || (bits >> ((c >> 5) & 7)) & 1 == 0 {
                return 0;
            }
        }
        self.fcd16_from_norm_data(c)
    }

    /** `getFCD16FromNormData`. */
    fn fcd16_from_norm_data(&self, mut c: u32) -> u16 {
        let mut norm16 = self.norm16(c);
        if norm16 >= self.limit_no_no {
            if norm16 >= MIN_NORMAL_MAYBE_YES {
                // A combining mark: lccc = tccc = ccc.
                let cc = u16::from(cc_from_normal_yes_or_maybe(norm16));
                return cc | (cc << 8);
            } else if norm16 >= self.min_maybe_yes {
                return 0;
            } else if norm16 < self.min_maybe_no {
                let delta_trail_cc = norm16 & DELTA_TCCC_MASK;
                if delta_trail_cc <= DELTA_TCCC_1 {
                    return delta_trail_cc >> OFFSET_SHIFT;
                }
                // Maps to a code point that is comp-yes with ccc 0.
                c = self.map_algorithmic(c, norm16);
                norm16 = self.raw_norm16(c);
            }
        }
        if norm16 <= self.min_yes_no || self.is_hangul_lvt(norm16) {
            // No decomposition, or a Hangul syllable.
            return 0;
        }
        let m = self.data_index(norm16);
        let first = self.extra.get(m);
        let mut fcd16 = first >> 8;
        if first & MAPPING_HAS_CCC_LCCC_WORD != 0 {
            fcd16 |= self.extra.get(m - 1) & 0xff00;
        }
        fcd16
    }

    /** `getCCFromYesOrMaybeYesCP`: the ccc of `c`, for a code point that does not decompose. */
    #[inline]
    fn cc_of(&self, c: u32) -> u8 {
        if c < self.min_comp_no_maybe_cp {
            0
        } else {
            cc_from_yes_or_maybe_yes(self.norm16(c))
        }
    }

    /** `mapAlgorithmic`: the code point an algorithmic `norm16` maps `c` to. */
    #[inline]
    fn map_algorithmic(&self, c: u32, norm16: u16) -> u32 {
        (c as i32 + i32::from(norm16 >> DELTA_SHIFT) - i32::from(self.center_no_no_delta)) as u32
    }

    /** `getData`: the extra data index of the mapping of `norm16`. */
    #[inline]
    fn data_index(&self, norm16: u16) -> usize {
        let n = if norm16 >= self.min_maybe_no {
            norm16 - self.min_maybe_no + self.limit_no_no
        } else {
            norm16
        };
        usize::from(n >> OFFSET_SHIFT)
    }

    /** `isHangulLV`. */
    #[inline]
    fn is_hangul_lv(&self, norm16: u16) -> bool {
        norm16 == self.min_yes_no
    }

    /** `isHangulLVT`. */
    #[inline]
    fn is_hangul_lvt(&self, norm16: u16) -> bool {
        norm16 == self.min_yes_no_mappings_only | HAS_COMP_BOUNDARY_AFTER
    }

    /** `isMostDecompYesAndZeroCC`. */
    #[inline]
    fn is_most_decomp_yes_and_zero_cc(&self, norm16: u16) -> bool {
        norm16 < self.min_yes_no || norm16 == MIN_NORMAL_MAYBE_YES || norm16 == JAMO_VT
    }

    /**
     * `getDecomposition`: call `f` with each code point of the canonical decomposition of
     * `c`, or with `c` itself when it does not decompose.
     *
     * # Examples
     *
     * ```ignore
     * let mut d = Vec::new();
     * norm.for_each_decomposed(0xe9, |c| d.push(c));
     * assert_eq!(d, [0x65, 0x301]);
     * ```
     */
    pub(crate) fn for_each_decomposed(&self, mut c: u32, mut f: impl FnMut(u32)) {
        if c < self.min_decomp_no_cp {
            return f(c);
        }
        let mut norm16 = self.norm16(c);
        if norm16 >= self.min_maybe_yes {
            return f(c);
        }
        if self.limit_no_no <= norm16 && norm16 < self.min_maybe_no {
            // Maps to a code point, which might decompose further.
            c = self.map_algorithmic(c, norm16);
            norm16 = self.raw_norm16(c);
        }
        if norm16 < self.min_yes_no {
            f(c)
        } else if self.is_hangul_lv(norm16) || self.is_hangul_lvt(norm16) {
            for_each_jamo(c, f)
        } else {
            let m = self.data_index(norm16);
            let length = usize::from(self.extra.get(m) & MAPPING_LENGTH_MASK);
            for_each_utf16(self.extra, m + 1, length, f)
        }
    }

    /**
     * `decompose(src, dest)`: NFD of the code points `src`, into `dest` (cleared first).
     *
     * # Examples
     *
     * ```ignore
     * let mut nfd = Vec::new();
     * norm.decompose(&[0x61, 0x301, 0x323], &mut nfd);
     * assert_eq!(nfd, [0x61, 0x323, 0x301]);
     * ```
     */
    pub(crate) fn decompose(&self, src: &[u32], dest: &mut Vec<u32>) {
        dest.clear();
        let mut buffer = ReorderingBuffer {
            norm: self,
            buf: dest,
            reorder_start: 0,
            last_cc: 0,
        };
        for &c in src {
            let norm16 = self.raw_norm16(c);
            if c < self.min_decomp_no_cp || self.is_most_decomp_yes_and_zero_cc(norm16) {
                buffer.append_zero_cc(c);
            } else {
                self.decompose_one(c, norm16, &mut buffer);
            }
        }
    }

    /** `decompose(c, norm16, buffer)`: append the decomposition of `c` to `buffer`. */
    fn decompose_one(&self, mut c: u32, mut norm16: u16, buffer: &mut ReorderingBuffer<'_>) {
        if norm16 >= self.limit_no_no {
            if norm16 >= self.min_maybe_yes {
                return buffer.append(c, cc_from_yes_or_maybe_yes(norm16));
            } else if norm16 < self.min_maybe_no {
                // Maps to a code point that is comp-yes with ccc 0.
                c = self.map_algorithmic(c, norm16);
                norm16 = self.raw_norm16(c);
            }
        }
        if norm16 < self.min_yes_no {
            return buffer.append(c, 0);
        }
        if self.is_hangul_lv(norm16) || self.is_hangul_lvt(norm16) {
            return for_each_jamo(c, |j| buffer.append_zero_cc(j));
        }
        let m = self.data_index(norm16);
        let first = self.extra.get(m);
        let length = usize::from(first & MAPPING_LENGTH_MASK);
        let trail_cc = (first >> 8) as u8;
        let lead_cc = if first & MAPPING_HAS_CCC_LCCC_WORD != 0 {
            (self.extra.get(m - 1) >> 8) as u8
        } else {
            0
        };
        buffer.append_mapping(self.extra, m + 1, length, lead_cc, trail_cc);
    }
}

/**
 * ICU's `ReorderingBuffer` over code points: appends code points with their ccc and
 * brings each run of combining marks into canonical order as it goes.
 */
struct ReorderingBuffer<'a> {
    norm: &'a Norm,
    buf: &'a mut Vec<u32>,
    /** No code point moves before this index: the one before it has ccc 0 or 1. */
    reorder_start: usize,
    /** The ccc of the last code point. */
    last_cc: u8,
}

impl ReorderingBuffer<'_> {
    /** `appendZeroCC`. */
    fn append_zero_cc(&mut self, c: u32) {
        self.buf.push(c);
        self.last_cc = 0;
        self.reorder_start = self.buf.len();
    }

    /** `append(c, cc)`. */
    fn append(&mut self, c: u32, cc: u8) {
        if self.last_cc <= cc || cc == 0 {
            self.buf.push(c);
            self.last_cc = cc;
            if cc <= 1 {
                self.reorder_start = self.buf.len();
            }
        } else {
            self.insert(c, cc);
        }
    }

    /** `insert`: put `c` (with `0 < cc < last_cc`) after the last code point with ccc <= `cc`. */
    fn insert(&mut self, c: u32, cc: u8) {
        // Skip the last code point, whose ccc is last_cc > cc, then go back while the
        // code point before has a greater ccc.
        let mut at = self.buf.len() - 1;
        while self.reorder_start < at && self.norm.cc_of(self.buf[at - 1]) > cc {
            at -= 1;
        }
        self.buf.insert(at, c);
        if cc <= 1 {
            self.reorder_start = at + 1;
        }
    }

    /** `append(s, length, isNFD, leadCC, trailCC)`: append a decomposition mapping. */
    fn append_mapping(&mut self, units: U16s, at: usize, length: usize, lead_cc: u8, trail_cc: u8) {
        if length == 0 {
            return;
        }
        if self.last_cc <= lead_cc || lead_cc == 0 {
            let start = self.buf.len();
            for_each_utf16(units, at, length, |c| self.buf.push(c));
            if trail_cc <= 1 {
                self.reorder_start = self.buf.len();
            } else if lead_cc <= 1 {
                self.reorder_start = start + 1;
            }
            self.last_cc = trail_cc;
        } else {
            let mut cps = [0u32; 31];
            let mut n = 0;
            for_each_utf16(units, at, length, |c| {
                cps[n] = c;
                n += 1;
            });
            self.insert(cps[0], lead_cc);
            for (i, &c) in cps[..n].iter().enumerate().skip(1) {
                let cc = if i + 1 < n {
                    cc_from_yes_or_maybe_yes(self.norm.raw_norm16(c))
                } else {
                    trail_cc
                };
                self.append(c, cc);
            }
        }
    }
}

/** `getCCFromNormalYesOrMaybe`. */
#[inline]
fn cc_from_normal_yes_or_maybe(norm16: u16) -> u8 {
    (norm16 >> OFFSET_SHIFT) as u8
}

/** `getCCFromYesOrMaybeYes`. */
#[inline]
fn cc_from_yes_or_maybe_yes(norm16: u16) -> u8 {
    if norm16 >= MIN_NORMAL_MAYBE_YES {
        cc_from_normal_yes_or_maybe(norm16)
    } else {
        0
    }
}

/** `Hangul::decompose`: call `f` with the jamo of the Hangul syllable `c`. */
fn for_each_jamo(c: u32, mut f: impl FnMut(u32)) {
    let c = c - HANGUL_BASE;
    let t = c % JAMO_T_COUNT;
    let lv = c / JAMO_T_COUNT;
    f(JAMO_L_BASE + lv / JAMO_V_COUNT);
    f(JAMO_V_BASE + lv % JAMO_V_COUNT);
    if t != 0 {
        f(JAMO_T_BASE + t);
    }
}

/** Call `f` with each code point of the `length` UTF-16 units of `units` from `at`. */
fn for_each_utf16(units: U16s, at: usize, length: usize, mut f: impl FnMut(u32)) {
    let mut i = at;
    let end = at + length;
    while i < end {
        let u = u32::from(units.get(i));
        i += 1;
        if (0xd800..0xdc00).contains(&u) && i < end {
            let t = u32::from(units.get(i));
            if (0xdc00..0xe000).contains(&t) {
                i += 1;
                f(0x10000 + ((u - 0xd800) << 10) + (t - 0xdc00));
                continue;
            }
        }
        f(u);
    }
}
