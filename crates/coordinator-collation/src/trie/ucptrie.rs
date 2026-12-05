/*!
 * ICU's `UCPTrie` of type "fast" with 16-bit values (`ucptrie.h`,
 * `ucptrie_openFromBinary`): the map from code point to `norm16` of the normalization
 * data.
 *
 * The serialized form is a 16-byte header, the `u16` index, and the `u16` data. A BMP code
 * point's value is in the 64-value data block its fast index entry names; a supplementary
 * one goes through three index levels, whose last may hold 18-bit data offsets in groups
 * of nine `u16` per eight offsets.
 */

use crate::view::{U16s, u16_at, u32_at};

/** `"Tri3"`, the signature of the header. */
const SIGNATURE: u32 = 0x5472_6933;
/** The size of the header. */
const HEADER: usize = 16;
/** `UCPTRIE_FAST_SHIFT`: a BMP data block covers 64 code points. */
const FAST_SHIFT: u32 = 6;
/** `UCPTRIE_FAST_DATA_MASK`. */
const FAST_DATA_MASK: u32 = (1 << FAST_SHIFT) - 1;
/** `UCPTRIE_SHIFT_3`: a small data block covers 16 code points. */
const SHIFT_3: u32 = 4;
/** `UCPTRIE_SHIFT_2`: an index-2 entry covers 512 code points. */
const SHIFT_2: u32 = 5 + SHIFT_3;
/** `UCPTRIE_SHIFT_1`: an index-1 entry covers 16384 code points. */
const SHIFT_1: u32 = 5 + SHIFT_2;
/** `UCPTRIE_BMP_INDEX_LENGTH`. */
const BMP_INDEX_LENGTH: u32 = 0x10000 >> FAST_SHIFT;
/** `UCPTRIE_OMITTED_BMP_INDEX_1_LENGTH`. */
const OMITTED_BMP_INDEX_1_LENGTH: u32 = 0x10000 >> SHIFT_1;
/** `UCPTRIE_INDEX_2_MASK`. */
const INDEX_2_MASK: u32 = (1 << (SHIFT_1 - SHIFT_2)) - 1;
/** `UCPTRIE_INDEX_3_MASK`. */
const INDEX_3_MASK: u32 = (1 << (SHIFT_2 - SHIFT_3)) - 1;
/** `UCPTRIE_SMALL_DATA_MASK`. */
const SMALL_DATA_MASK: u32 = (1 << SHIFT_3) - 1;
/** `UCPTRIE_ERROR_VALUE_NEG_DATA_OFFSET`. */
const ERROR_VALUE_NEG_DATA_OFFSET: u32 = 1;
/** `UCPTRIE_HIGH_VALUE_NEG_DATA_OFFSET`. */
const HIGH_VALUE_NEG_DATA_OFFSET: u32 = 2;

/** A fast 16-bit `UCPTrie` over embedded bytes. */
#[derive(Debug, Clone, Copy)]
pub(crate) struct UCPTrie {
    /** The fast BMP index, then the index-1, index-2 and index-3 tables. */
    index: U16s,
    /** The data. */
    data: U16s,
    /** The first code point of the range up to U+10FFFF that has one value. */
    high_start: u32,
}

impl UCPTrie {
    /**
     * Read the trie that `bytes` starts with.
     *
     * # Returns
     *
     * The trie and the number of bytes it takes.
     *
     * # Errors
     *
     * Fails when `bytes` is shorter than the header says, has no `Tri3` signature, or is
     * not a fast trie of 16-bit values.
     *
     * # Examples
     *
     * ```ignore
     * let (trie, _) = UCPTrie::new(&nrm[trie_offset..])?;
     * let norm16 = trie.get(0x00e9);
     * ```
     */
    pub(crate) fn new(bytes: &'static [u8]) -> Result<(UCPTrie, usize), String> {
        let field = |at: usize| {
            u16_at(bytes, at)
                .map(u32::from)
                .ok_or("the normalization trie is cut short")
        };
        if u32_at(bytes, 0) != Some(SIGNATURE) {
            return Err("the normalization trie has no Tri3 signature".into());
        }
        let options = field(4)?;
        // Type bits 7..6 are UCPTRIE_TYPE_FAST (0), value width bits 2..0 UCPTRIE_VALUE_BITS_16 (0).
        if (options >> 6) & 3 != 0 || options & 7 != 0 || options & 0x38 != 0 {
            return Err("the normalization trie is not a fast trie of 16-bit values".into());
        }
        let index_length = field(6)? as usize;
        let data_length = (((options & 0xf000) << 4) | field(8)?) as usize;
        let high_start = field(14)? << SHIFT_2;
        let length = HEADER + 2 * index_length + 2 * data_length;
        if bytes.len() < length || index_length < BMP_INDEX_LENGTH as usize || data_length < 2 {
            return Err("the normalization trie is shorter than its header says".into());
        }
        let trie = UCPTrie {
            index: U16s(&bytes[HEADER..HEADER + 2 * index_length]),
            data: U16s(&bytes[HEADER + 2 * index_length..length]),
            high_start,
        };
        Ok((trie, length))
    }

    /** The value of the code point `c` (`UCPTRIE_FAST_GET`); above U+10FFFF the error value. */
    #[inline]
    pub(crate) fn get(&self, c: u32) -> u16 {
        let i = if c <= 0xffff {
            self.fast_index(c)
        } else if c <= 0x10ffff {
            self.small_index(c)
        } else {
            self.data.len() as u32 - ERROR_VALUE_NEG_DATA_OFFSET
        };
        self.data.get(i as usize)
    }

    /** `_UCPTRIE_FAST_INDEX`: the data offset of the BMP code point `c`. */
    #[inline(always)]
    fn fast_index(&self, c: u32) -> u32 {
        u32::from(self.index.get((c >> FAST_SHIFT) as usize)) + (c & FAST_DATA_MASK)
    }

    /** `_UCPTRIE_SMALL_INDEX` and `ucptrie_internalSmallIndex` of a supplementary `c`. */
    #[inline]
    fn small_index(&self, c: u32) -> u32 {
        if c >= self.high_start {
            return self.data.len() as u32 - HIGH_VALUE_NEG_DATA_OFFSET;
        }
        let i1 = (c >> SHIFT_1) + BMP_INDEX_LENGTH - OMITTED_BMP_INDEX_1_LENGTH;
        let i2 = u32::from(self.index.get(i1 as usize)) + ((c >> SHIFT_2) & INDEX_2_MASK);
        let mut i3_block = u32::from(self.index.get(i2 as usize));
        let mut i3 = (c >> SHIFT_3) & INDEX_3_MASK;
        let data_block = if i3_block & 0x8000 == 0 {
            // 16-bit data offsets.
            u32::from(self.index.get((i3_block + i3) as usize))
        } else {
            // 18-bit data offsets, in groups of 9 entries per 8 offsets: the first entry of
            // a group holds bits 17..16 of each of the group's offsets.
            i3_block = (i3_block & 0x7fff) + (i3 & !7) + (i3 >> 3);
            i3 &= 7;
            let high = (u32::from(self.index.get(i3_block as usize)) << (2 + 2 * i3)) & 0x30000;
            high | u32::from(self.index.get((i3_block + 1 + i3) as usize))
        };
        data_block + (c & SMALL_DATA_MASK)
    }
}
