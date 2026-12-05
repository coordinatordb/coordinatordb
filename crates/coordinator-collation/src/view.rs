/*!
 * Typed views of the little-endian arrays in the embedded data, read in place.
 *
 * The blob is `include_bytes!` data, so its alignment is 1: an array of `u16` or `u32`
 * is read element by element with `from_le_bytes`, which compiles to one unaligned load
 * and one bounds check, without copying the array or any `unsafe` cast.
 */

/** An array of `u16` in little-endian bytes. */
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct U16s(pub(crate) &'static [u8]);

impl U16s {
    /** The element `i`. Panics past the end, which the data checks at load time rule out. */
    #[inline(always)]
    pub(crate) fn get(self, i: usize) -> u16 {
        let b = &self.0[2 * i..2 * i + 2];
        u16::from_le_bytes([b[0], b[1]])
    }

    /** The number of elements. */
    pub(crate) fn len(self) -> usize {
        self.0.len() / 2
    }

    /** The elements from `i` on. */
    pub(crate) fn from(self, i: usize) -> U16s {
        U16s(&self.0[(2 * i).min(self.0.len())..])
    }
}

/** An array of `u32` in little-endian bytes. */
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct U32s(pub(crate) &'static [u8]);

impl U32s {
    /** The element `i`. Panics past the end, which the data checks at load time rule out. */
    #[inline(always)]
    pub(crate) fn get(self, i: usize) -> u32 {
        let b = &self.0[4 * i..4 * i + 4];
        u32::from_le_bytes([b[0], b[1], b[2], b[3]])
    }

    /** The number of elements. */
    pub(crate) fn len(self) -> usize {
        self.0.len() / 4
    }

    /** The elements from `i` on. */
    pub(crate) fn from(self, i: usize) -> U32s {
        U32s(&self.0[(4 * i).min(self.0.len())..])
    }

    /** The elements in order. */
    pub(crate) fn iter(self) -> impl Iterator<Item = u32> {
        (0..self.len()).map(move |i| self.get(i))
    }
}

/** An array of `u64` in little-endian bytes. */
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct U64s(pub(crate) &'static [u8]);

impl U64s {
    /** The element `i`. Panics past the end, which the data checks at load time rule out. */
    #[inline(always)]
    pub(crate) fn get(self, i: usize) -> u64 {
        let b = &self.0[8 * i..8 * i + 8];
        u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
    }

    /** The number of elements. */
    #[cfg(test)]
    pub(crate) fn len(self) -> usize {
        self.0.len() / 8
    }
}

/** The `u32` at the byte offset `at` of `bytes`, or `None` past the end. */
pub(crate) fn u32_at(bytes: &[u8], at: usize) -> Option<u32> {
    let b = bytes.get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

/** The `u16` at the byte offset `at` of `bytes`, or `None` past the end. */
pub(crate) fn u16_at(bytes: &[u8], at: usize) -> Option<u16> {
    let b = bytes.get(at..at.checked_add(2)?)?;
    Some(u16::from_le_bytes([b[0], b[1]]))
}

#[cfg(test)]
mod tests {
    use super::{U16s, U32s, U64s, u16_at, u32_at};

    #[test]
    fn elements_are_little_endian() {
        static B: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
        assert_eq!(U16s(&B).get(1), 0x0403);
        assert_eq!(U16s(&B).len(), 4);
        assert_eq!(U16s(&B).from(3).get(0), 0x0807);
        assert_eq!(U32s(&B).get(1), 0x0807_0605);
        assert_eq!(U64s(&B).get(0), 0x0807_0605_0403_0201);
        assert_eq!(u32_at(&B, 4), Some(0x0807_0605));
        assert_eq!(u32_at(&B, 5), None);
        assert_eq!(u16_at(&B, 6), Some(0x0807));
    }
}
