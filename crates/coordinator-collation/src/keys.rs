/*!
 * Sort keys: ICU's `CollationKeys::writeSortKeyUpToQuaternary` (`collationkeys.cpp`) and
 * the identical level of `RuleBasedCollator` in BOCSU (`bocsu.cpp`).
 *
 * A key holds the primary weights of the CEs, then, each after a `01` separator, the
 * secondary, case, tertiary, and quaternary levels the strength asks for, then the
 * identical level. Runs of common weights are compressed into one byte, primaries with a
 * compressible lead byte keep it once per run, and a variable CE under `shifted` moves its
 * primary to the quaternary level. Keys end without a terminating zero: a key that is a
 * prefix of another sorts first anyway.
 *
 * The identical level orders as the engine's comparison (`compareUTF8`) does, which is
 * not ICU's own sort key: each code point is decomposed by itself (without canonical
 * reordering) after the FCD check of `kk`, U+FFFE sorts below every other code point, and
 * the end of the text below that.
 */

use crate::ce::{COMMON_WEIGHT16, LEVEL_SEPARATOR_BYTE, MERGE_SEPARATOR_PRIMARY, NO_CE_PRIMARY};
use crate::data::CollationData;
use crate::iter::{CollationIterator, FcdUtf8, Input, Utf8};
use crate::norm::Norm;
use crate::settings::{
    BACKWARD_SECONDARY, CASE_LEVEL, CHECK_FCD, IDENTICAL, NUMERIC, PRIMARY, Settings, UPPER_FIRST,
};

/** `Collation::MERGE_SEPARATOR_BYTE`: the primary lead byte of U+FFFE. */
const MERGE_SEPARATOR_BYTE: u32 = 2;
/** `PRIMARY_COMPRESSION_LOW_BYTE`, `_HIGH_BYTE`: end a run of compressed primaries. */
const PRIMARY_COMPRESSION_LOW_BYTE: u8 = 3;
const PRIMARY_COMPRESSION_HIGH_BYTE: u8 = 0xff;
/** `NO_CE_WEIGHT16`: the secondary and tertiary weight of the end, the separator `01`. */
const NO_CE_WEIGHT16: u32 = 0x0100;

/** The level flags of `Collation::Level`. */
const PRIMARY_LEVEL_FLAG: u32 = 2;
const SECONDARY_LEVEL_FLAG: u32 = 4;
const CASE_LEVEL_FLAG: u32 = 8;
const TERTIARY_LEVEL_FLAG: u32 = 0x10;
const QUATERNARY_LEVEL_FLAG: u32 = 0x20;
/**
 * `levelMasks`: per strength the levels up to it, without the case level, which does not
 * depend on the strength, and without the identical level, written apart.
 */
const LEVEL_MASKS: [u32; 16] = [2, 6, 0x16, 0x36, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x36];

/** The compression of common weights, per level (`collationkeys.h`). */
const SEC_COMMON_LOW: u32 = 5;
const SEC_COMMON_MIDDLE: u32 = SEC_COMMON_LOW + 0x20;
const SEC_COMMON_HIGH: u32 = SEC_COMMON_LOW + 0x40;
const SEC_COMMON_MAX_COUNT: u32 = 0x21;
const CASE_LOWER_FIRST_COMMON_LOW: u32 = 1;
const CASE_LOWER_FIRST_COMMON_MIDDLE: u32 = 7;
const CASE_LOWER_FIRST_COMMON_HIGH: u32 = 13;
const CASE_LOWER_FIRST_COMMON_MAX_COUNT: u32 = 7;
const CASE_UPPER_FIRST_COMMON_LOW: u32 = 3;
const CASE_UPPER_FIRST_COMMON_MAX_COUNT: u32 = 13;
const TER_ONLY_COMMON_LOW: u32 = 5;
const TER_ONLY_COMMON_MIDDLE: u32 = TER_ONLY_COMMON_LOW + 0x60;
const TER_ONLY_COMMON_HIGH: u32 = TER_ONLY_COMMON_LOW + 0xc0;
const TER_ONLY_COMMON_MAX_COUNT: u32 = 0x61;
const TER_LOWER_FIRST_COMMON_LOW: u32 = 5;
const TER_LOWER_FIRST_COMMON_MIDDLE: u32 = TER_LOWER_FIRST_COMMON_LOW + 0x20;
const TER_LOWER_FIRST_COMMON_HIGH: u32 = TER_LOWER_FIRST_COMMON_LOW + 0x40;
const TER_LOWER_FIRST_COMMON_MAX_COUNT: u32 = 0x21;
const TER_UPPER_FIRST_COMMON_LOW: u32 = 5 + 0x80;
const TER_UPPER_FIRST_COMMON_MIDDLE: u32 = TER_UPPER_FIRST_COMMON_LOW + 0x20;
const TER_UPPER_FIRST_COMMON_HIGH: u32 = TER_UPPER_FIRST_COMMON_LOW + 0x40;
const TER_UPPER_FIRST_COMMON_MAX_COUNT: u32 = 0x21;
const QUAT_COMMON_LOW: u32 = 0x1c;
const QUAT_COMMON_MIDDLE: u32 = QUAT_COMMON_LOW + 0x70;
const QUAT_COMMON_HIGH: u32 = QUAT_COMMON_LOW + 0xe0;
const QUAT_COMMON_MAX_COUNT: u32 = 0x71;
/** `QUAT_SHIFTED_LIMIT_BYTE`: keeps shifted primaries below the compressed commons. */
const QUAT_SHIFTED_LIMIT_BYTE: u32 = QUAT_COMMON_LOW - 1;

/** BOCSU (`bocsu.h`): differences of code points in bytes `03..FF`. */
const SLOPE_MIN: i32 = 3;
const SLOPE_MAX: i32 = 0xff;
const SLOPE_MIDDLE: i32 = 0x81;
const SLOPE_TAIL_COUNT: i32 = SLOPE_MAX - SLOPE_MIN + 1;
const SLOPE_SINGLE: i32 = 80;
const SLOPE_LEAD_2: i32 = 42;
const SLOPE_LEAD_3: i32 = 3;
const SLOPE_REACH_POS_1: i32 = SLOPE_SINGLE;
const SLOPE_REACH_NEG_1: i32 = -SLOPE_SINGLE;
const SLOPE_REACH_POS_2: i32 = SLOPE_LEAD_2 * SLOPE_TAIL_COUNT + (SLOPE_LEAD_2 - 1);
const SLOPE_REACH_NEG_2: i32 = -SLOPE_REACH_POS_2 - 1;
const SLOPE_REACH_POS_3: i32 = SLOPE_LEAD_3 * SLOPE_TAIL_COUNT * SLOPE_TAIL_COUNT
    + (SLOPE_LEAD_3 - 1) * SLOPE_TAIL_COUNT
    + (SLOPE_TAIL_COUNT - 1);
const SLOPE_REACH_NEG_3: i32 = -SLOPE_REACH_POS_3 - 1;
const SLOPE_START_POS_2: i32 = SLOPE_MIDDLE + SLOPE_SINGLE + 1;
const SLOPE_START_POS_3: i32 = SLOPE_START_POS_2 + SLOPE_LEAD_2;
const SLOPE_START_NEG_2: i32 = SLOPE_MIDDLE + SLOPE_REACH_NEG_1;
const SLOPE_START_NEG_3: i32 = SLOPE_START_NEG_2 - SLOPE_LEAD_2;

/** The bytes a [`Level`] holds without the heap. */
const LEVEL_INLINE: usize = 64;

/**
 * The bytes of one level of a key, until it is appended after the primaries
 * (`SortKeyLevel`): inline for a short text, on the heap past that.
 */
struct Level {
    inline: [u8; LEVEL_INLINE],
    /** Every byte, once there are more than [`LEVEL_INLINE`]. */
    more: Vec<u8>,
    length: usize,
}

impl Level {
    fn new() -> Level {
        Level {
            inline: [0; LEVEL_INLINE],
            more: Vec::new(),
            length: 0,
        }
    }

    #[inline]
    fn push(&mut self, b: u32) {
        let b = b as u8;
        if self.length < LEVEL_INLINE {
            self.inline[self.length] = b;
        } else {
            if self.length == LEVEL_INLINE {
                self.more.reserve(2 * LEVEL_INLINE);
                self.more.extend_from_slice(&self.inline);
            }
            self.more.push(b);
        }
        self.length += 1;
    }

    fn bytes(&self) -> &[u8] {
        if self.length <= LEVEL_INLINE {
            &self.inline[..self.length]
        } else {
            &self.more
        }
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        if self.length <= LEVEL_INLINE {
            &mut self.inline[..self.length]
        } else {
            &mut self.more
        }
    }

    fn is_empty(&self) -> bool {
        self.length == 0
    }

    /** `appendWeight16`: the one or two bytes of the nonzero 16-bit weight `w`. */
    #[inline]
    fn append_weight16(&mut self, w: u32) {
        self.push(w >> 8);
        if w & 0xff != 0 {
            self.push(w);
        }
    }

    /** `appendWeight32`: the bytes of the nonzero primary `p` up to its last nonzero one. */
    fn append_weight32(&mut self, p: u32) {
        self.push(p >> 24);
        for shift in [16, 8, 0] {
            if (p >> shift) & 0xff == 0 {
                break;
            }
            self.push(p >> shift);
        }
    }

    /** `appendReverseWeight16`: [`Level::append_weight16`] with the bytes swapped, to reverse later. */
    #[inline]
    fn append_reverse_weight16(&mut self, w: u32) {
        if w & 0xff != 0 {
            self.push(w);
        }
        self.push(w >> 8);
    }

    /** `appendTo`: every byte but the last, the separator that ends the level. */
    fn append_to(&self, out: &mut Vec<u8>) {
        let b = self.bytes();
        out.extend_from_slice(&b[..b.len() - 1]);
    }
}

/**
 * Append the sort key of the text `s` (bytes, read as UTF-8 with U+FFFD for each maximal
 * ill-formed subsequence) under the collation data `data` and `settings` to `out`.
 *
 * # Examples
 *
 * ```ignore
 * let mut key = Vec::new();
 * write_sort_key(collation.data(), &collation.settings, "ab".as_bytes(), &mut key);
 * ```
 */
pub(crate) fn write_sort_key(
    data: &'static CollationData,
    settings: &Settings,
    s: &[u8],
    out: &mut Vec<u8>,
) {
    let text = String::from_utf8_lossy(s);
    let text = text.as_bytes();
    let numeric = settings.options & NUMERIC != 0;
    let check_fcd = settings.options & CHECK_FCD != 0;
    if check_fcd {
        write_up_to_quaternary(
            &mut CollationIterator::new(data, numeric, FcdUtf8::new(text, data.norm)),
            data,
            settings,
            out,
        );
    } else {
        write_up_to_quaternary(
            &mut CollationIterator::new(data, numeric, Utf8::new(text)),
            data,
            settings,
            out,
        );
    }
    if settings.strength() == IDENTICAL {
        out.push(LEVEL_SEPARATOR_BYTE);
        if check_fcd {
            write_identical_level(data.norm, FcdUtf8::new(text, data.norm), out);
        } else {
            write_identical_level(data.norm, Utf8::new(text), out);
        }
    }
}

/** `writeSortKeyUpToQuaternary`: the levels of the CEs of `iter`, from the primary on. */
fn write_up_to_quaternary<I: Input>(
    iter: &mut CollationIterator<I>,
    data: &CollationData,
    settings: &Settings,
    out: &mut Vec<u8>,
) {
    let options = settings.options;
    let strength = settings.strength();
    let mut levels = LEVEL_MASKS[strength as usize];
    if options & CASE_LEVEL != 0 {
        levels |= CASE_LEVEL_FLAG;
    }
    // Under shifted, + 1 so that "<" tests it and primary ignorables test out early.
    let variable_top = if settings.is_shifted() {
        settings.variable_top + 1
    } else {
        0
    };
    let tertiary_mask = settings.tertiary_mask();
    let backward = options & BACKWARD_SECONDARY != 0;
    let upper_first = options & UPPER_FIRST != 0;

    let mut cases = Level::new();
    let mut secondaries = Level::new();
    let mut tertiaries = Level::new();
    let mut quaternaries = Level::new();

    // The last compressible primary, reordered; 0 for none.
    let mut prev_reordered_primary = 0u32;
    let mut common_cases = 0u32;
    let mut common_secondaries = 0u32;
    let mut common_tertiaries = 0u32;
    let mut common_quaternaries = 0u32;
    let mut prev_secondary = 0u32;
    let mut sec_segment_start = 0usize;

    loop {
        let mut ce = iter.next_ce();
        let mut p = (ce >> 32) as u32;
        if p < variable_top && p > MERGE_SEPARATOR_PRIMARY {
            // A variable CE: its primary goes to the quaternary level, and the primary
            // ignorables after it are ignored, until a CE that is not variable.
            if common_quaternaries != 0 {
                common_quaternaries -= 1;
                while common_quaternaries >= QUAT_COMMON_MAX_COUNT {
                    quaternaries.push(QUAT_COMMON_MIDDLE);
                    common_quaternaries -= QUAT_COMMON_MAX_COUNT;
                }
                // Shifted primaries are below the common weight.
                quaternaries.push(QUAT_COMMON_LOW + common_quaternaries);
                common_quaternaries = 0;
            }
            loop {
                if levels & QUATERNARY_LEVEL_FLAG != 0 {
                    if settings.has_reordering() {
                        p = settings.reorder(p);
                    }
                    if p >> 24 >= QUAT_SHIFTED_LIMIT_BYTE {
                        // Keep shifted lead bytes out of the common compression range.
                        quaternaries.push(QUAT_SHIFTED_LIMIT_BYTE);
                    }
                    quaternaries.append_weight32(p);
                }
                loop {
                    ce = iter.next_ce();
                    p = (ce >> 32) as u32;
                    if p != 0 {
                        break;
                    }
                }
                if !(p < variable_top && p > MERGE_SEPARATOR_PRIMARY) {
                    break;
                }
            }
        }
        // The CE is primary ignorable, the end, the merge separator, or a primary CE, and
        // not variable. At the end, the levels finish their compression below.
        if p > NO_CE_PRIMARY && levels & PRIMARY_LEVEL_FLAG != 0 {
            // Compressibility is a property of the primary before reordering.
            let is_compressible = data.is_compressible_lead_byte(p >> 24);
            if settings.has_reordering() {
                p = settings.reorder(p);
            }
            let p1 = p >> 24;
            if !is_compressible || p1 != prev_reordered_primary >> 24 {
                if prev_reordered_primary != 0 {
                    if p < prev_reordered_primary {
                        // No terminator at the end of the level or of a merged segment.
                        if p1 > MERGE_SEPARATOR_BYTE {
                            out.push(PRIMARY_COMPRESSION_LOW_BYTE);
                        }
                    } else {
                        out.push(PRIMARY_COMPRESSION_HIGH_BYTE);
                    }
                }
                out.push(p1 as u8);
                prev_reordered_primary = if is_compressible { p } else { 0 };
            }
            let rest = [(p >> 16) as u8, (p >> 8) as u8, p as u8];
            if rest[0] != 0 {
                let n = if rest[1] == 0 {
                    1
                } else if rest[2] == 0 {
                    2
                } else {
                    3
                };
                out.extend_from_slice(&rest[..n]);
            }
        }

        let lower32 = ce as u32;
        if lower32 == 0 {
            // Completely ignorable: no other level has a weight.
            continue;
        }

        if levels & SECONDARY_LEVEL_FLAG != 0 {
            let s = lower32 >> 16;
            if s == 0 {
                // Secondary ignorable.
            } else if s == COMMON_WEIGHT16 && (!backward || p != MERGE_SEPARATOR_PRIMARY) {
                common_secondaries += 1;
            } else if !backward {
                if common_secondaries != 0 {
                    common_secondaries -= 1;
                    while common_secondaries >= SEC_COMMON_MAX_COUNT {
                        secondaries.push(SEC_COMMON_MIDDLE);
                        common_secondaries -= SEC_COMMON_MAX_COUNT;
                    }
                    let b = if s < COMMON_WEIGHT16 {
                        SEC_COMMON_LOW + common_secondaries
                    } else {
                        SEC_COMMON_HIGH - common_secondaries
                    };
                    secondaries.push(b);
                    common_secondaries = 0;
                }
                secondaries.append_weight16(s);
            } else {
                if common_secondaries != 0 {
                    // The weights go in reversed; the level is reversed back below.
                    common_secondaries -= 1;
                    let remainder = common_secondaries % SEC_COMMON_MAX_COUNT;
                    let b = if prev_secondary < COMMON_WEIGHT16 {
                        SEC_COMMON_LOW + remainder
                    } else {
                        SEC_COMMON_HIGH - remainder
                    };
                    secondaries.push(b);
                    common_secondaries -= remainder;
                    while common_secondaries > 0 {
                        secondaries.push(SEC_COMMON_MIDDLE);
                        common_secondaries -= SEC_COMMON_MAX_COUNT;
                    }
                }
                if 0 < p && p <= MERGE_SEPARATOR_PRIMARY {
                    // Backward secondaries compare backward within each segment between
                    // merge separators (U+FFFE): reverse the segment.
                    let length = secondaries.length;
                    if sec_segment_start + 1 < length {
                        secondaries.bytes_mut()[sec_segment_start..].reverse();
                    }
                    secondaries.push(if p == NO_CE_PRIMARY {
                        u32::from(LEVEL_SEPARATOR_BYTE)
                    } else {
                        MERGE_SEPARATOR_BYTE
                    });
                    prev_secondary = 0;
                    sec_segment_start = secondaries.length;
                } else {
                    secondaries.append_reverse_weight16(s);
                    prev_secondary = s;
                }
            }
        }

        if levels & CASE_LEVEL_FLAG != 0 {
            // At primary strength the case weights of primary ignorables are ignored, else
            // those of secondary ignorables (see ICU's `CollationCompare`).
            let ignored = if strength == PRIMARY {
                p == 0
            } else {
                lower32 <= 0xffff
            };
            if !ignored {
                // The case bits and the tertiary lead byte.
                let mut c = (lower32 >> 8) & 0xff;
                if c & 0xc0 == 0 && c > u32::from(LEVEL_SEPARATOR_BYTE) {
                    common_cases += 1;
                } else {
                    if !upper_first {
                        // Lower first: common weights compress to the nibbles 1..7..13, mixed
                        // is 14, upper 15. A level of common weights alone is left out: the
                        // level above already tells the lengths apart.
                        if common_cases != 0
                            && (c > u32::from(LEVEL_SEPARATOR_BYTE) || !cases.is_empty())
                        {
                            common_cases -= 1;
                            while common_cases >= CASE_LOWER_FIRST_COMMON_MAX_COUNT {
                                cases.push(CASE_LOWER_FIRST_COMMON_MIDDLE << 4);
                                common_cases -= CASE_LOWER_FIRST_COMMON_MAX_COUNT;
                            }
                            let b = if c <= u32::from(LEVEL_SEPARATOR_BYTE) {
                                CASE_LOWER_FIRST_COMMON_LOW + common_cases
                            } else {
                                CASE_LOWER_FIRST_COMMON_HIGH - common_cases
                            };
                            cases.push(b << 4);
                            common_cases = 0;
                        }
                        if c > u32::from(LEVEL_SEPARATOR_BYTE) {
                            c = (CASE_LOWER_FIRST_COMMON_HIGH + (c >> 6)) << 4;
                        }
                    } else {
                        // Upper first: common weights compress to the nibbles 3..15, mixed is
                        // 2, upper 1; the common weight is the highest, so they only go up.
                        if common_cases != 0 {
                            common_cases -= 1;
                            while common_cases >= CASE_UPPER_FIRST_COMMON_MAX_COUNT {
                                cases.push(CASE_UPPER_FIRST_COMMON_LOW << 4);
                                common_cases -= CASE_UPPER_FIRST_COMMON_MAX_COUNT;
                            }
                            cases.push((CASE_UPPER_FIRST_COMMON_LOW + common_cases) << 4);
                            common_cases = 0;
                        }
                        if c > u32::from(LEVEL_SEPARATOR_BYTE) {
                            c = (CASE_UPPER_FIRST_COMMON_LOW - (c >> 6)) << 4;
                        }
                    }
                    // The separator 01, or a nibble in the high half.
                    cases.push(c);
                }
            }
        }

        if levels & TERTIARY_LEVEL_FLAG != 0 {
            let mut t = lower32 & tertiary_mask;
            if t == COMMON_WEIGHT16 {
                common_tertiaries += 1;
            } else if tertiary_mask & 0x8000 == 0 {
                // No case bits: lead bytes 06..3F move to C6..FF for a wide common range.
                if common_tertiaries != 0 {
                    common_tertiaries -= 1;
                    while common_tertiaries >= TER_ONLY_COMMON_MAX_COUNT {
                        tertiaries.push(TER_ONLY_COMMON_MIDDLE);
                        common_tertiaries -= TER_ONLY_COMMON_MAX_COUNT;
                    }
                    let b = if t < COMMON_WEIGHT16 {
                        TER_ONLY_COMMON_LOW + common_tertiaries
                    } else {
                        TER_ONLY_COMMON_HIGH - common_tertiaries
                    };
                    tertiaries.push(b);
                    common_tertiaries = 0;
                }
                if t > COMMON_WEIGHT16 {
                    t += 0xc000;
                }
                tertiaries.append_weight16(t);
            } else if !upper_first {
                // Case first lower: lead bytes 06..BF move to 46..FF.
                if common_tertiaries != 0 {
                    common_tertiaries -= 1;
                    while common_tertiaries >= TER_LOWER_FIRST_COMMON_MAX_COUNT {
                        tertiaries.push(TER_LOWER_FIRST_COMMON_MIDDLE);
                        common_tertiaries -= TER_LOWER_FIRST_COMMON_MAX_COUNT;
                    }
                    let b = if t < COMMON_WEIGHT16 {
                        TER_LOWER_FIRST_COMMON_LOW + common_tertiaries
                    } else {
                        TER_LOWER_FIRST_COMMON_HIGH - common_tertiaries
                    };
                    tertiaries.push(b);
                    common_tertiaries = 0;
                }
                if t > COMMON_WEIGHT16 {
                    t += 0x4000;
                }
                tertiaries.append_weight16(t);
            } else {
                // Case first upper. The case bits of primary and secondary CEs are inverted;
                // tertiary CEs keep their artificial upper case so that they stay above:
                // separator 01 stays, lower 02..04 to 82..84, common 05 to the compression
                // range 85..C5, lower 06..3F to C6..FF, mixed 42..7F stays, upper 82..BF to
                // 02..3F, tertiary CEs 86..BF to C6..FF.
                if t <= NO_CE_WEIGHT16 {
                    // A separator.
                } else if lower32 > 0xffff {
                    t ^= 0xc000;
                    if t < (TER_UPPER_FIRST_COMMON_HIGH << 8) {
                        t -= 0x4000;
                    }
                } else {
                    t += 0x4000;
                }
                if common_tertiaries != 0 {
                    common_tertiaries -= 1;
                    while common_tertiaries >= TER_UPPER_FIRST_COMMON_MAX_COUNT {
                        tertiaries.push(TER_UPPER_FIRST_COMMON_MIDDLE);
                        common_tertiaries -= TER_UPPER_FIRST_COMMON_MAX_COUNT;
                    }
                    let b = if t < (TER_UPPER_FIRST_COMMON_LOW << 8) {
                        TER_UPPER_FIRST_COMMON_LOW + common_tertiaries
                    } else {
                        TER_UPPER_FIRST_COMMON_HIGH - common_tertiaries
                    };
                    tertiaries.push(b);
                    common_tertiaries = 0;
                }
                tertiaries.append_weight16(t);
            }
        }

        if levels & QUATERNARY_LEVEL_FLAG != 0 {
            let mut q = lower32 & 0xffff;
            if q & 0xc0 == 0 && q > NO_CE_WEIGHT16 {
                common_quaternaries += 1;
            } else if q == NO_CE_WEIGHT16 && !settings.is_shifted() && quaternaries.is_empty() {
                // Non-ignorable with common quaternaries alone writes nothing: there are as
                // many of them as tertiaries, and only shifted primaries are below common.
                quaternaries.push(u32::from(LEVEL_SEPARATOR_BYTE));
            } else {
                q = if q == NO_CE_WEIGHT16 {
                    u32::from(LEVEL_SEPARATOR_BYTE)
                } else {
                    0xfc + ((q >> 6) & 3)
                };
                if common_quaternaries != 0 {
                    common_quaternaries -= 1;
                    while common_quaternaries >= QUAT_COMMON_MAX_COUNT {
                        quaternaries.push(QUAT_COMMON_MIDDLE);
                        common_quaternaries -= QUAT_COMMON_MAX_COUNT;
                    }
                    let b = if q < QUAT_COMMON_LOW {
                        QUAT_COMMON_LOW + common_quaternaries
                    } else {
                        QUAT_COMMON_HIGH - common_quaternaries
                    };
                    quaternaries.push(b);
                    common_quaternaries = 0;
                }
                quaternaries.push(q);
            }
        }

        if lower32 >> 24 == u32::from(LEVEL_SEPARATOR_BYTE) {
            // The end of the text.
            break;
        }
    }

    // The levels after the primary.
    if levels & SECONDARY_LEVEL_FLAG != 0 {
        out.push(LEVEL_SEPARATOR_BYTE);
        secondaries.append_to(out);
    }
    if levels & CASE_LEVEL_FLAG != 0 {
        out.push(LEVEL_SEPARATOR_BYTE);
        // Two nibbles a byte, without the separator that ends the level.
        let nibbles = cases.bytes();
        let mut b = 0u8;
        for &c in &nibbles[..nibbles.len() - 1] {
            if b == 0 {
                b = c;
            } else {
                out.push(b | (c >> 4));
                b = 0;
            }
        }
        if b != 0 {
            out.push(b);
        }
    }
    if levels & TERTIARY_LEVEL_FLAG != 0 {
        out.push(LEVEL_SEPARATOR_BYTE);
        tertiaries.append_to(out);
    }
    if levels & QUATERNARY_LEVEL_FLAG != 0 {
        out.push(LEVEL_SEPARATOR_BYTE);
        quaternaries.append_to(out);
    }
}

/**
 * The identical level of the code points of `input`: each decomposed by itself, in BOCSU
 * (`u_writeIdenticalLevelRun`), U+FFFE as byte `02`.
 */
fn write_identical_level<I: Input>(norm: &Norm, mut input: I, out: &mut Vec<u8>) {
    let mut prev = 0i32;
    while let Some(c) = input.next_code_point() {
        norm.for_each_decomposed(c, |c| {
            // The difference is to the middle of the previous code point's 128-block, or of
            // the Unihan block, so that text of one script takes about a byte a code point.
            prev = if !(0x4e00..0xa000).contains(&prev) {
                (prev & !0x7f) - SLOPE_REACH_NEG_1
            } else {
                0x9fff - SLOPE_REACH_POS_2
            };
            if c == 0xfffe {
                // The merge separator, below every difference.
                out.push(2);
                prev = 0;
            } else {
                write_diff(c as i32 - prev, out);
                prev = c as i32;
            }
        });
    }
}

/** `NEGDIVMOD`: `n / d` rounded down and the remainder `0..d`. */
#[inline]
fn neg_div_mod(n: i32, d: i32) -> (i32, i32) {
    (n.div_euclid(d), n.rem_euclid(d))
}

/** `u_writeDiff`: the BOCSU bytes of the code point difference `diff`, 1 to 4 of them. */
fn write_diff(diff: i32, out: &mut Vec<u8>) {
    let tail = |d: i32| (SLOPE_MIN + d) as u8;
    if diff >= SLOPE_REACH_NEG_1 {
        if diff <= SLOPE_REACH_POS_1 {
            out.push((SLOPE_MIDDLE + diff) as u8);
        } else if diff <= SLOPE_REACH_POS_2 {
            out.extend_from_slice(&[
                (SLOPE_START_POS_2 + diff / SLOPE_TAIL_COUNT) as u8,
                tail(diff % SLOPE_TAIL_COUNT),
            ]);
        } else if diff <= SLOPE_REACH_POS_3 {
            let b2 = tail(diff % SLOPE_TAIL_COUNT);
            let diff = diff / SLOPE_TAIL_COUNT;
            let b1 = tail(diff % SLOPE_TAIL_COUNT);
            out.extend_from_slice(&[(SLOPE_START_POS_3 + diff / SLOPE_TAIL_COUNT) as u8, b1, b2]);
        } else {
            let b3 = tail(diff % SLOPE_TAIL_COUNT);
            let diff = diff / SLOPE_TAIL_COUNT;
            let b2 = tail(diff % SLOPE_TAIL_COUNT);
            let diff = diff / SLOPE_TAIL_COUNT;
            let b1 = tail(diff % SLOPE_TAIL_COUNT);
            out.extend_from_slice(&[SLOPE_MAX as u8, b1, b2, b3]);
        }
    } else if diff >= SLOPE_REACH_NEG_2 {
        let (diff, m) = neg_div_mod(diff, SLOPE_TAIL_COUNT);
        out.extend_from_slice(&[(SLOPE_START_NEG_2 + diff) as u8, tail(m)]);
    } else if diff >= SLOPE_REACH_NEG_3 {
        let (diff, m2) = neg_div_mod(diff, SLOPE_TAIL_COUNT);
        let (diff, m1) = neg_div_mod(diff, SLOPE_TAIL_COUNT);
        out.extend_from_slice(&[(SLOPE_START_NEG_3 + diff) as u8, tail(m1), tail(m2)]);
    } else {
        let (diff, m3) = neg_div_mod(diff, SLOPE_TAIL_COUNT);
        let (diff, m2) = neg_div_mod(diff, SLOPE_TAIL_COUNT);
        let (_, m1) = neg_div_mod(diff, SLOPE_TAIL_COUNT);
        out.extend_from_slice(&[SLOPE_MIN as u8, tail(m1), tail(m2), tail(m3)]);
    }
}
