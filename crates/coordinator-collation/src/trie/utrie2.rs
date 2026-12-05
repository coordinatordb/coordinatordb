/*!
 * ICU's `UTrie2` with 32-bit values (`utrie2.h`, `utrie2_openFromSerialized`): the map
 * from code point to `CE32` of the collation data.
 *
 * The serialized form is a 16-byte header, the `u16` index, and the `u32` data. A BMP code
 * point's value is in the data block that the index-2 entry of its 32-code-point block
 * names; a supplementary one goes through an index-1 table first. Lead surrogates as code
 * points have index-2 entries of their own (the `LSCP` block), apart from the entries of
 * lead surrogate code units, which carry `LEAD_SURROGATE_TAG` data for UTF-16 iteration;
 * the crate looks up code points only.
 */

use crate::view::{U16s, U32s, u16_at, u32_at};

/** `"Tri2"`, the signature of the header. */
const SIGNATURE: u32 = 0x5472_6932;
/** The size of the header. */
const HEADER: usize = 16;
/** `UTRIE2_SHIFT_2`: a data block covers 32 code points. */
const SHIFT_2: u32 = 5;
/** `UTRIE2_SHIFT_1`: an index-1 entry covers 2048 code points. */
const SHIFT_1: u32 = 11;
/** `UTRIE2_INDEX_SHIFT`: index-2 entries are data offsets shifted right by 2. */
const INDEX_SHIFT: u32 = 2;
/** `UTRIE2_DATA_MASK`. */
const DATA_MASK: u32 = (1 << SHIFT_2) - 1;
/** `UTRIE2_INDEX_2_MASK`. */
const INDEX_2_MASK: u32 = (1 << (SHIFT_1 - SHIFT_2)) - 1;
/** `UTRIE2_LSCP_INDEX_2_OFFSET`: the index-2 entries of lead surrogate code points. */
const LSCP_INDEX_2_OFFSET: u32 = 0x10000 >> SHIFT_2;
/** `UTRIE2_UTF8_2B_INDEX_2_OFFSET`: the data offsets of the 2-byte UTF-8 lead bytes. */
const UTF8_2B_INDEX_2_OFFSET: u32 = LSCP_INDEX_2_OFFSET + (0x400 >> SHIFT_2);
/** `UTRIE2_INDEX_1_OFFSET`: the index-1 table of the supplementary code points. */
const INDEX_1_OFFSET: u32 = UTF8_2B_INDEX_2_OFFSET + (0x800 >> 6);
/** `UTRIE2_OMITTED_BMP_INDEX_1_LENGTH`: the BMP has no index-1 entries. */
const OMITTED_BMP_INDEX_1_LENGTH: u32 = 0x10000 >> SHIFT_1;
/** `UTRIE2_BAD_UTF8_DATA_OFFSET`: the data of a value outside U+0000..U+10FFFF. */
const BAD_DATA_OFFSET: u32 = 0x80;

/** A 32-bit `UTrie2` over embedded bytes. */
#[derive(Debug, Clone, Copy)]
pub(crate) struct UTrie2 {
    /** The index-2 tables, the 2-byte UTF-8 table, and the index-1 table. */
    index: U16s,
    /** The data. */
    data: U32s,
    /** The first code point of the range up to U+10FFFF that has one value. */
    high_start: u32,
    /** The data offset of that value. */
    high_value_index: u32,
}

impl UTrie2 {
    /**
     * Read the trie that `bytes` starts with, and check that every lookup stays inside it.
     *
     * # Returns
     *
     * The trie and the number of bytes it takes.
     *
     * # Errors
     *
     * Fails when `bytes` is shorter than the header says, has no `Tri2` signature, does
     * not hold 32-bit values, or has an index entry that points past its data.
     *
     * # Examples
     *
     * ```ignore
     * let (trie, length) = UTrie2::new(&payload[trie_offset..])?;
     * let ce32 = trie.get('a' as u32);
     * ```
     */
    pub(crate) fn new(bytes: &'static [u8]) -> Result<(UTrie2, usize), String> {
        let field = |at: usize| {
            u16_at(bytes, at)
                .map(u32::from)
                .ok_or("the collation trie is cut short")
        };
        if u32_at(bytes, 0) != Some(SIGNATURE) {
            return Err("the collation trie has no Tri2 signature".into());
        }
        // UTRIE2_32_VALUE_BITS is 1.
        if field(4)? & 0xf != 1 {
            return Err("the collation trie does not hold 32-bit values".into());
        }
        let index_length = field(6)? as usize;
        let data_length = (field(8)? << INDEX_SHIFT) as usize;
        let high_start = field(14)? << SHIFT_1;
        let length = HEADER + 2 * index_length + 4 * data_length;
        if bytes.len() < length || data_length < 0xc0 || index_length < INDEX_1_OFFSET as usize {
            return Err("the collation trie is shorter than its header says".into());
        }
        let index = U16s(&bytes[HEADER..HEADER + 2 * index_length]);
        let data = U32s(&bytes[HEADER + 2 * index_length..length]);

        // The index holds index-2 entries (data blocks of 32 values) for the BMP and the
        // lead surrogate code points, then the 2-byte UTF-8 table (data blocks of 64
        // values), then the index-1 table of the supplementary code points below the high
        // start (index-2 blocks of 64 entries), then those blocks; the index may end with
        // padding (0xffff) that no lookup reaches. Checking every entry a lookup reads
        // keeps every lookup in bounds.
        let index_1_length = (high_start.saturating_sub(0x10000) >> SHIFT_1) as usize;
        let index_1 = INDEX_1_OFFSET as usize..INDEX_1_OFFSET as usize + index_1_length;
        if index_1.end > index_length {
            return Err("the collation trie index-1 table is cut short".into());
        }
        let data_entry = |i: usize| -> Result<(), String> {
            if ((index.get(i) as usize) << INDEX_SHIFT) + (DATA_MASK as usize) < data_length {
                Ok(())
            } else {
                Err(format!("the collation trie entry {i} points past its data"))
            }
        };
        for i in 0..UTF8_2B_INDEX_2_OFFSET as usize {
            data_entry(i)?;
        }
        for i in UTF8_2B_INDEX_2_OFFSET as usize..INDEX_1_OFFSET as usize {
            if index.get(i) as usize + 0x3f >= data_length {
                return Err(format!("the collation trie entry {i} points past its data"));
            }
        }
        for i in index_1 {
            let block = index.get(i) as usize;
            if block + (INDEX_2_MASK as usize) >= index_length {
                return Err(format!(
                    "the collation trie entry {i} points past its index"
                ));
            }
            for j in block..=block + INDEX_2_MASK as usize {
                data_entry(j)?;
            }
        }
        let trie = UTrie2 {
            index,
            data,
            high_start,
            high_value_index: (data_length - 4) as u32,
        };
        Ok((trie, length))
    }

    /**
     * The value of the code point `c` (`UTRIE2_GET32`): the `CE32` of a collation trie.
     * A value above U+10FFFF has the trie's error value.
     */
    #[inline]
    pub(crate) fn get(&self, c: u32) -> u32 {
        if c < 0xd800 {
            self.data.get(self.bmp(0, c))
        } else if c <= 0xffff {
            let offset = if c <= 0xdbff {
                LSCP_INDEX_2_OFFSET - (0xd800 >> SHIFT_2)
            } else {
                0
            };
            self.data.get(self.bmp(offset, c))
        } else if c > 0x10ffff {
            self.data.get(BAD_DATA_OFFSET as usize)
        } else {
            self.get_supplementary(c)
        }
    }

    /**
     * The value of the code point `c` below U+D800 or in U+E000..U+FFFF
     * (`UTRIE2_GET32_FROM_U16_SINGLE_LEAD` of a code unit that is no lead surrogate).
     */
    #[inline(always)]
    pub(crate) fn get_bmp(&self, c: u32) -> u32 {
        self.data.get(self.bmp(0, c))
    }

    /**
     * The value of the code point U+0080..U+07FF with the UTF-8 lead byte `lead` (`C2`..
     * `DF`) and the low 6 bits `t1` of its trail byte: the 2-byte table of `_UTRIE2_U8_NEXT`.
     */
    #[inline(always)]
    pub(crate) fn get_two_byte(&self, lead: u8, t1: u8) -> u32 {
        let block = self
            .index
            .get((UTF8_2B_INDEX_2_OFFSET - 0xc0) as usize + usize::from(lead))
            as usize;
        self.data.get(block + usize::from(t1))
    }

    /** The value of the ASCII code point `c`: the first 128 data entries are ASCII's. */
    #[inline(always)]
    pub(crate) fn get_ascii(&self, c: u8) -> u32 {
        self.data.get(usize::from(c))
    }

    /** The value of the supplementary code point `c` (`UTRIE2_GET32_FROM_SUPP`). */
    #[inline]
    pub(crate) fn get_supplementary(&self, c: u32) -> u32 {
        if c >= self.high_start {
            return self.data.get(self.high_value_index as usize);
        }
        let i1 = u32::from(
            self.index
                .get((INDEX_1_OFFSET - OMITTED_BMP_INDEX_1_LENGTH + (c >> SHIFT_1)) as usize),
        );
        let i2 = u32::from(
            self.index
                .get((i1 + ((c >> SHIFT_2) & INDEX_2_MASK)) as usize),
        );
        self.data
            .get(((i2 << INDEX_SHIFT) + (c & DATA_MASK)) as usize)
    }

    /** `_UTRIE2_INDEX_RAW`: the data offset of the BMP `c` from the index-2 entries at `offset`. */
    #[inline(always)]
    fn bmp(&self, offset: u32, c: u32) -> usize {
        ((u32::from(self.index.get((offset + (c >> SHIFT_2)) as usize)) << INDEX_SHIFT)
            + (c & DATA_MASK)) as usize
    }
}
