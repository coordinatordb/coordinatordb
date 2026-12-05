/*!
 * Collation elements, as ICU's `collation.h` and `collation.cpp` define them.
 *
 * A collation element (CE) is 64 bits: a 32-bit primary weight, a 16-bit secondary weight,
 * and 16 bits of case (2), tertiary (6 + 6, of which 2 hold the quaternary of `shifted`).
 * The data stores most characters as a 32-bit `CE32`: a simple CE32 is `ppppsstt`
 * (2-byte primary, secondary byte, tertiary byte); a CE32 whose low byte is `0xc0` or
 * more is special, and its low 4 bits are a tag that says how to get the CEs.
 */

/** `LEVEL_SEPARATOR_BYTE`: between the levels of a sort key. */
pub(crate) const LEVEL_SEPARATOR_BYTE: u8 = 1;
/** `MERGE_SEPARATOR_PRIMARY`: the primary of U+FFFE. */
pub(crate) const MERGE_SEPARATOR_PRIMARY: u32 = 0x0200_0000;
/** `COMMON_WEIGHT16`: the common secondary and tertiary weight. */
pub(crate) const COMMON_WEIGHT16: u32 = 0x0500;
/** `COMMON_SECONDARY_CE`: the middle 16 bits of a CE with the common secondary. */
const COMMON_SECONDARY_CE: u64 = 0x0500_0000;
/** `COMMON_TERTIARY_CE`: the low 16 bits of a CE with the common tertiary. */
const COMMON_TERTIARY_CE: u64 = 0x0500;
/** `COMMON_SEC_AND_TER_CE`: the low 32 bits of a CE with common secondary and tertiary. */
pub(crate) const COMMON_SEC_AND_TER_CE: u64 = 0x0500_0500;
/** `UNASSIGNED_IMPLICIT_BYTE`: the primary lead byte of unassigned code points. */
const UNASSIGNED_IMPLICIT_BYTE: u32 = 0xfe;
/** `FFFD_CE32`: the CE32 of U+FFFD, and of text that is not UTF-8. */
pub(crate) const FFFD_CE32: u32 = 0xffff_0505 - 0x20000;

/** `SPECIAL_CE32_LOW_BYTE`: a CE32 whose low byte is this or more is special. */
pub(crate) const SPECIAL_CE32_LOW_BYTE: u32 = 0xc0;
/** `FALLBACK_CE32`: look the character up in the base (root) data. */
pub(crate) const FALLBACK_CE32: u32 = SPECIAL_CE32_LOW_BYTE;
/** `LONG_PRIMARY_CE32_LOW_BYTE`: the low byte of a long-primary CE32. */
pub(crate) const LONG_PRIMARY_CE32_LOW_BYTE: u32 = 0xc1;
/** `NO_CE32`: the CEs are in the buffer already (a discontiguous contraction). */
pub(crate) const NO_CE32: u32 = 1;

/** `NO_CE_PRIMARY`: the primary of [`NO_CE`]. */
pub(crate) const NO_CE_PRIMARY: u32 = 1;
/** `NO_CE`: the end of the input. */
pub(crate) const NO_CE: u64 = 0x1_0100_0100;

/** `LONG_PRIMARY_TAG`: a 3-byte primary with common secondary and tertiary. */
pub(crate) const LONG_PRIMARY_TAG: u32 = 1;
/** `LONG_SECONDARY_TAG`: no primary; secondary in bits 31..16, tertiary in 15..8. */
pub(crate) const LONG_SECONDARY_TAG: u32 = 2;
/** `LATIN_EXPANSION_TAG`: two CEs `[pp, 05, tt] [00, ss, 05]` in one CE32. */
pub(crate) const LATIN_EXPANSION_TAG: u32 = 4;
/** `EXPANSION32_TAG`: CE32s at an index of the CE32 table. */
pub(crate) const EXPANSION32_TAG: u32 = 5;
/** `EXPANSION_TAG`: CEs at an index of the CE table. */
pub(crate) const EXPANSION_TAG: u32 = 6;
/** `PREFIX_TAG`: a prefix trie at an index of the contexts. */
pub(crate) const PREFIX_TAG: u32 = 8;
/** `CONTRACTION_TAG`: a contraction trie at an index of the contexts. */
pub(crate) const CONTRACTION_TAG: u32 = 9;
/** `DIGIT_TAG`: a decimal digit, its value in bits 11..8. */
pub(crate) const DIGIT_TAG: u32 = 10;
/** `U0000_TAG`: U+0000. */
pub(crate) const U0000_TAG: u32 = 11;
/** `HANGUL_TAG`: a Hangul syllable. */
pub(crate) const HANGUL_TAG: u32 = 12;
/** `OFFSET_TAG`: primaries in code point order from a data CE. */
pub(crate) const OFFSET_TAG: u32 = 14;
/** `IMPLICIT_TAG`: an unassigned code point, or a surrogate. */
pub(crate) const IMPLICIT_TAG: u32 = 15;

/** `CONTRACT_SINGLE_CP_NO_MATCH`: the character alone matches no suffix. */
pub(crate) const CONTRACT_SINGLE_CP_NO_MATCH: u32 = 0x100;
/** `CONTRACT_NEXT_CCC`: the first character of every suffix has lccc != 0. */
pub(crate) const CONTRACT_NEXT_CCC: u32 = 0x200;
/** `CONTRACT_TRAILING_CCC`: some suffix ends with lccc != 0. */
pub(crate) const CONTRACT_TRAILING_CCC: u32 = 0x400;
/** `HANGUL_NO_SPECIAL_JAMO`: no jamo CE32 is special. */
pub(crate) const HANGUL_NO_SPECIAL_JAMO: u32 = 0x100;

/** `isSpecialCE32`. */
#[inline(always)]
pub(crate) fn is_special(ce32: u32) -> bool {
    ce32 & 0xff >= SPECIAL_CE32_LOW_BYTE
}

/** `tagFromCE32`: the tag of a special CE32. */
#[inline(always)]
pub(crate) fn tag(ce32: u32) -> u32 {
    ce32 & 0xf
}

/** `hasCE32Tag`. */
#[inline]
pub(crate) fn has_tag(ce32: u32, t: u32) -> bool {
    is_special(ce32) && tag(ce32) == t
}

/** `indexFromCE32`: the data index of a special CE32. */
#[inline(always)]
pub(crate) fn index(ce32: u32) -> usize {
    (ce32 >> 13) as usize
}

/** `lengthFromCE32`: the expansion length of a special CE32. */
#[inline(always)]
pub(crate) fn length(ce32: u32) -> usize {
    ((ce32 >> 8) & 31) as usize
}

/** `digitFromCE32`: the digit value of a `DIGIT_TAG` CE32. */
#[inline]
pub(crate) fn digit(ce32: u32) -> u8 {
    ((ce32 >> 8) & 0xf) as u8
}

/** `ceFromSimpleCE32`: `ppppsstt` to `pppp0000ss00tt00`. */
#[inline(always)]
pub(crate) fn from_simple(ce32: u32) -> u64 {
    (u64::from(ce32 & 0xffff_0000) << 32)
        | (u64::from(ce32 & 0xff00) << 16)
        | (u64::from(ce32 & 0xff) << 8)
}

/** `ceFromLongPrimaryCE32`. */
#[inline(always)]
pub(crate) fn from_long_primary(ce32: u32) -> u64 {
    (u64::from(ce32 & 0xffff_ff00) << 32) | COMMON_SEC_AND_TER_CE
}

/** `ceFromLongSecondaryCE32`. */
#[inline]
pub(crate) fn from_long_secondary(ce32: u32) -> u64 {
    u64::from(ce32 & 0xffff_ff00)
}

/** `ceFromCE32`: the CE of a simple, long-primary, or long-secondary CE32. */
#[inline]
pub(crate) fn from_ce32(ce32: u32) -> u64 {
    let tertiary = ce32 & 0xff;
    if tertiary < SPECIAL_CE32_LOW_BYTE {
        from_simple(ce32)
    } else if tertiary & 0xf == LONG_PRIMARY_TAG {
        (u64::from(ce32 - tertiary) << 32) | COMMON_SEC_AND_TER_CE
    } else {
        u64::from(ce32 - tertiary)
    }
}

/** `latinCE0FromCE32`: the first CE of a Latin expansion. */
#[inline]
pub(crate) fn latin_ce0(ce32: u32) -> u64 {
    (u64::from(ce32 & 0xff00_0000) << 32) | COMMON_SECONDARY_CE | u64::from((ce32 & 0xff_0000) >> 8)
}

/** `latinCE1FromCE32`: the second CE of a Latin expansion. */
#[inline]
pub(crate) fn latin_ce1(ce32: u32) -> u64 {
    (u64::from(ce32 & 0xff00) << 16) | COMMON_TERTIARY_CE
}

/** `makeCE(p)`: the CE of the primary `p` with common secondary and tertiary. */
#[inline]
pub(crate) fn from_primary(p: u32) -> u64 {
    (u64::from(p) << 32) | COMMON_SEC_AND_TER_CE
}

/** `incThreeBytePrimaryByOffset`: the 3-byte primary `offset` steps after `base`. */
fn inc_three_byte_primary_by_offset(base: u32, compressible: bool, offset: i32) -> u32 {
    // The third byte, then the second, each from its minimum, modulo the usable values;
    // a compressible lead byte reserves 03 and FF of the second byte.
    let mut offset = offset + ((base >> 8) & 0xff) as i32 - 2;
    let mut primary = (((offset % 254) + 2) as u32) << 8;
    offset /= 254;
    if compressible {
        offset += ((base >> 16) & 0xff) as i32 - 4;
        primary |= (((offset % 251) + 4) as u32) << 16;
        offset /= 251;
    } else {
        offset += ((base >> 16) & 0xff) as i32 - 2;
        primary |= (((offset % 254) + 2) as u32) << 16;
        offset /= 254;
    }
    // The first byte, with no further overflow.
    primary | ((base & 0xff00_0000).wrapping_add((offset as u32) << 24))
}

/**
 * `getThreeBytePrimaryForOffsetData`: the primary of `c` from the data CE of its
 * `OFFSET_TAG` CE32: a 3-byte base primary, the base code point and the step per code
 * point, and whether the lead byte is compressible.
 */
pub(crate) fn primary_for_offset_data(c: u32, data_ce: u64) -> u32 {
    let p = (data_ce >> 32) as u32;
    let lower32 = data_ce as u32 as i32;
    let offset = (c as i32 - (lower32 >> 8)) * (lower32 & 0x7f);
    inc_three_byte_primary_by_offset(p, lower32 & 0x80 != 0, offset)
}

/** `unassignedPrimaryFromCodePoint`: the implicit primary of an unassigned code point. */
pub(crate) fn unassigned_primary(c: u32) -> u32 {
    // A gap before U+0000; a CE32 of no code point (`U_SENTINEL`, -1) is at 0, as in ICU.
    let mut c = c.wrapping_add(1);
    // Fourth byte: 18 values, every 14th byte value.
    let mut primary = 2 + (c % 18) * 14;
    c /= 18;
    // Third byte: 254 values.
    primary |= (2 + (c % 254)) << 8;
    c /= 254;
    // Second byte: 251 values 04..FE, without the primary compression bytes.
    primary |= (4 + (c % 251)) << 16;
    // One lead byte covers every code point.
    primary | (UNASSIGNED_IMPLICIT_BYTE << 24)
}

#[cfg(test)]
mod tests {
    use super::{FFFD_CE32, from_ce32, from_simple, latin_ce0, latin_ce1, unassigned_primary};

    #[test]
    fn ce32s_unpack_as_icu_unpacks_them() {
        assert_eq!(from_simple(FFFD_CE32), 0xfffd_0000_0500_0500);
        assert_eq!(from_ce32(0x1234_56c1), 0x1234_5600_0500_0500);
        assert_eq!(from_ce32(0x0500_05c2), 0x0500_0500);
        assert_eq!(latin_ce0(0x2a05_25c4), 0x2a00_0000_0500_0500);
        assert_eq!(latin_ce1(0x2a05_25c4), 0x2500_0500);
        assert_eq!(unassigned_primary(0x10ffff) >> 24, 0xfe);
        assert!(unassigned_primary(0x50000) < unassigned_primary(0x50001));
    }
}
