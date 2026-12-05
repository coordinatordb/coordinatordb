/*!
 * ICU's `UCharsTrie` (`ucharstrie.h`, `ucharstrie.cpp`): a trie of UTF-16 strings with
 * 32-bit values, read one code unit at a time. The collation data stores the prefixes and
 * the contraction suffixes of a character in one, with a `CE32` per string.
 *
 * A node is a branch (a lead unit below `0x30`: a binary search over the next units,
 * then a linear list), a linear match (`0x30..0x40`: up to 16 units that must follow), or
 * a value (`0x40` and up: a final value, or an intermediate value before another node).
 */

use crate::view::U16s;

/** `kMaxBranchLinearSubNodeLength`: a branch this short is a linear list. */
const MAX_BRANCH_LINEAR_SUB_NODE_LENGTH: u32 = 5;
/** `kMinLinearMatch`: the first lead unit of a linear-match node. */
const MIN_LINEAR_MATCH: u32 = 0x30;
/** `kMinValueLead`: the first lead unit of a value node. */
const MIN_VALUE_LEAD: u32 = 0x40;
/** `kNodeTypeMask`: the node type under an intermediate value. */
const NODE_TYPE_MASK: u32 = MIN_VALUE_LEAD - 1;
/** `kValueIsFinal`: the value ends the string; no node follows. */
const VALUE_IS_FINAL: u32 = 0x8000;
/** `kMinTwoUnitValueLead`. */
const MIN_TWO_UNIT_VALUE_LEAD: u32 = 0x4000;
/** `kThreeUnitValueLead`. */
const THREE_UNIT_VALUE_LEAD: u32 = 0x7fff;
/** `kMinTwoUnitNodeValueLead`. */
const MIN_TWO_UNIT_NODE_VALUE_LEAD: u32 = 0x4040;
/** `kThreeUnitNodeValueLead`. */
const THREE_UNIT_NODE_VALUE_LEAD: u32 = 0x7fc0;
/** `kMinTwoUnitDeltaLead`. */
const MIN_TWO_UNIT_DELTA_LEAD: u32 = 0xfc00;
/** `kThreeUnitDeltaLead`. */
const THREE_UNIT_DELTA_LEAD: u32 = 0xffff;

/** `UStringTrieResult`: what the last unit did to the match. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Match {
    /** `USTRINGTRIE_NO_MATCH`: the string so far is no prefix of any string of the trie. */
    Mismatch,
    /** The string so far is a prefix of a string, and has no value. */
    NoValue,
    /** The string so far has a value, and no string continues it. */
    Final,
    /** The string so far has a value, and longer strings continue it. */
    Intermediate,
}

impl Match {
    /** `USTRINGTRIE_HAS_VALUE`: the string so far has a value. */
    #[inline]
    pub(crate) fn has_value(self) -> bool {
        matches!(self, Match::Final | Match::Intermediate)
    }

    /** `USTRINGTRIE_HAS_NEXT`: longer strings continue the string so far. */
    #[inline]
    pub(crate) fn has_next(self) -> bool {
        matches!(self, Match::NoValue | Match::Intermediate)
    }
}

/** A saved position of a [`UCharsTrie`] (`UCharsTrie::State`), to return to. */
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct State {
    pos: Option<usize>,
    remaining: i32,
}

/** A reader of one serialized trie, with its position in it. */
#[derive(Debug, Clone, Copy)]
pub(crate) struct UCharsTrie {
    /** The trie: its root node is the first unit. */
    units: U16s,
    /** The next node or unit to read; `None` once the match failed. */
    pos: Option<usize>,
    /** The units left of the current linear-match node, minus 1; -1 outside one. */
    remaining: i32,
}

impl UCharsTrie {
    /** A reader of the trie whose root node starts `units`, at the root. */
    pub(crate) fn new(units: U16s) -> UCharsTrie {
        UCharsTrie {
            units,
            pos: Some(0),
            remaining: -1,
        }
    }

    /** Return to the root. */
    pub(crate) fn reset(&mut self) {
        self.pos = Some(0);
        self.remaining = -1;
    }

    /** The position, for [`UCharsTrie::reset_to_state`]. */
    pub(crate) fn save_state(&self) -> State {
        State {
            pos: self.pos,
            remaining: self.remaining,
        }
    }

    /** Return to the position `state` that [`UCharsTrie::save_state`] gave. */
    pub(crate) fn reset_to_state(&mut self, state: State) {
        self.pos = state.pos;
        self.remaining = state.remaining;
    }

    /** `firstForCodePoint`: match the code point `c` from the root. */
    pub(crate) fn first_for_code_point(&mut self, c: u32) -> Match {
        self.remaining = -1;
        if c <= 0xffff {
            self.next_impl(0, c)
        } else if self.next_impl(0, lead(c)).has_next() {
            self.next(trail(c))
        } else {
            Match::Mismatch
        }
    }

    /** `nextForCodePoint`: match the code point `c` after the string so far. */
    pub(crate) fn next_for_code_point(&mut self, c: u32) -> Match {
        if c <= 0xffff {
            self.next(c)
        } else if self.next(lead(c)).has_next() {
            self.next(trail(c))
        } else {
            Match::Mismatch
        }
    }

    /**
     * `getValue`: the value of the string so far. Only after a match that
     * [`Match::has_value`].
     */
    pub(crate) fn value(&self) -> u32 {
        let pos = self.pos.expect("a trie value after a match");
        let lead = self.unit(pos);
        if lead & VALUE_IS_FINAL != 0 {
            self.read_value(pos + 1, lead & 0x7fff)
        } else {
            self.read_node_value(pos + 1, lead)
        }
    }

    /** The code unit at `i`. */
    #[inline(always)]
    fn unit(&self, i: usize) -> u32 {
        u32::from(self.units.get(i))
    }

    /** `next(uchar)`: match the code unit `u` after the string so far. */
    fn next(&mut self, u: u32) -> Match {
        let Some(mut pos) = self.pos else {
            return Match::Mismatch;
        };
        let length = self.remaining;
        if length >= 0 {
            // The rest of a linear-match node.
            if u == self.unit(pos) {
                pos += 1;
                self.remaining = length - 1;
                self.pos = Some(pos);
                let node = self.unit(pos);
                return if length - 1 < 0 && node >= MIN_VALUE_LEAD {
                    value_result(node)
                } else {
                    Match::NoValue
                };
            }
            self.pos = None;
            return Match::Mismatch;
        }
        self.next_impl(pos, u)
    }

    /** `nextImpl`: match the code unit `u` against the node at `pos`. */
    fn next_impl(&mut self, mut pos: usize, u: u32) -> Match {
        let mut node = self.unit(pos);
        pos += 1;
        loop {
            if node < MIN_LINEAR_MATCH {
                return self.branch_next(pos, node, u);
            } else if node < MIN_VALUE_LEAD {
                // Match the first of length+1 units.
                let length = (node - MIN_LINEAR_MATCH) as i32 - 1;
                if u != self.unit(pos) {
                    break;
                }
                pos += 1;
                self.remaining = length;
                self.pos = Some(pos);
                let node = self.unit(pos);
                return if length < 0 && node >= MIN_VALUE_LEAD {
                    value_result(node)
                } else {
                    Match::NoValue
                };
            } else if node & VALUE_IS_FINAL != 0 {
                // No further matching units.
                break;
            } else {
                // Skip an intermediate value.
                pos = skip_node_value(pos, node);
                node &= NODE_TYPE_MASK;
            }
        }
        self.pos = None;
        Match::Mismatch
    }

    /** `branchNext`: match `u` in the branch at `pos` whose lead unit is `length`. */
    fn branch_next(&mut self, mut pos: usize, mut length: u32, u: u32) -> Match {
        if length == 0 {
            length = self.unit(pos);
            pos += 1;
        }
        length += 1;
        // A binary search over the branch's units.
        while length > MAX_BRANCH_LINEAR_SUB_NODE_LENGTH {
            let unit = self.unit(pos);
            pos += 1;
            if u < unit {
                length >>= 1;
                pos = self.jump_by_delta(pos);
            } else {
                length -= length >> 1;
                pos = self.skip_delta(pos);
            }
        }
        // A linear search over the last few units; length >= 2 here.
        loop {
            let unit = self.unit(pos);
            pos += 1;
            if u == unit {
                let mut node = self.unit(pos);
                let result = if node & VALUE_IS_FINAL != 0 {
                    // Leave the final value for value() to read.
                    Match::Final
                } else {
                    // The non-final value is the jump delta.
                    pos += 1;
                    let delta = if node < MIN_TWO_UNIT_VALUE_LEAD {
                        node
                    } else if node < THREE_UNIT_VALUE_LEAD {
                        let d = ((node - MIN_TWO_UNIT_VALUE_LEAD) << 16) | self.unit(pos);
                        pos += 1;
                        d
                    } else {
                        let d = (self.unit(pos) << 16) | self.unit(pos + 1);
                        pos += 2;
                        d
                    };
                    pos += delta as usize;
                    node = self.unit(pos);
                    if node >= MIN_VALUE_LEAD {
                        value_result(node)
                    } else {
                        Match::NoValue
                    }
                };
                self.pos = Some(pos);
                return result;
            }
            length -= 1;
            pos = self.skip_value_at(pos);
            if length <= 1 {
                break;
            }
        }
        if u == self.unit(pos) {
            pos += 1;
            self.pos = Some(pos);
            let node = self.unit(pos);
            if node >= MIN_VALUE_LEAD {
                value_result(node)
            } else {
                Match::NoValue
            }
        } else {
            self.pos = None;
            Match::Mismatch
        }
    }

    /** `readValue`: the value whose lead unit (bit 15 cleared) is `lead`, its rest at `pos`. */
    fn read_value(&self, pos: usize, lead: u32) -> u32 {
        if lead < MIN_TWO_UNIT_VALUE_LEAD {
            lead
        } else if lead < THREE_UNIT_VALUE_LEAD {
            ((lead - MIN_TWO_UNIT_VALUE_LEAD) << 16) | self.unit(pos)
        } else {
            (self.unit(pos) << 16) | self.unit(pos + 1)
        }
    }

    /** `readNodeValue`: the intermediate value whose lead unit is `lead`, its rest at `pos`. */
    fn read_node_value(&self, pos: usize, lead: u32) -> u32 {
        if lead < MIN_TWO_UNIT_NODE_VALUE_LEAD {
            (lead >> 6) - 1
        } else if lead < THREE_UNIT_NODE_VALUE_LEAD {
            (((lead & 0x7fc0) - MIN_TWO_UNIT_NODE_VALUE_LEAD) << 10) | self.unit(pos)
        } else {
            (self.unit(pos) << 16) | self.unit(pos + 1)
        }
    }

    /** `skipValue(pos)`: the position after the value that starts at `pos`. */
    fn skip_value_at(&self, pos: usize) -> usize {
        let lead = self.unit(pos) & 0x7fff;
        if lead >= MIN_TWO_UNIT_VALUE_LEAD {
            if lead < THREE_UNIT_VALUE_LEAD {
                pos + 2
            } else {
                pos + 3
            }
        } else {
            pos + 1
        }
    }

    /** `jumpByDelta`: the position the delta at `pos` jumps to. */
    fn jump_by_delta(&self, mut pos: usize) -> usize {
        let mut delta = self.unit(pos);
        pos += 1;
        if delta >= MIN_TWO_UNIT_DELTA_LEAD {
            if delta == THREE_UNIT_DELTA_LEAD {
                delta = (self.unit(pos) << 16) | self.unit(pos + 1);
                pos += 2;
            } else {
                delta = ((delta - MIN_TWO_UNIT_DELTA_LEAD) << 16) | self.unit(pos);
                pos += 1;
            }
        }
        pos + delta as usize
    }

    /** `skipDelta`: the position after the delta at `pos`. */
    fn skip_delta(&self, pos: usize) -> usize {
        let delta = self.unit(pos);
        if delta >= MIN_TWO_UNIT_DELTA_LEAD {
            if delta == THREE_UNIT_DELTA_LEAD {
                pos + 3
            } else {
                pos + 2
            }
        } else {
            pos + 1
        }
    }
}

/** `valueResult`: the match of a value node with the lead unit `node`. */
#[inline]
fn value_result(node: u32) -> Match {
    if node & VALUE_IS_FINAL != 0 {
        Match::Final
    } else {
        Match::Intermediate
    }
}

/** `skipNodeValue`: the position after the intermediate value whose lead unit is `lead`. */
#[inline]
fn skip_node_value(pos: usize, lead: u32) -> usize {
    if lead >= MIN_TWO_UNIT_NODE_VALUE_LEAD {
        if lead < THREE_UNIT_NODE_VALUE_LEAD {
            pos + 1
        } else {
            pos + 2
        }
    } else {
        pos
    }
}

/** The lead surrogate of the supplementary code point `c`. */
#[inline]
fn lead(c: u32) -> u32 {
    (c >> 10) + 0xd7c0
}

/** The trail surrogate of the supplementary code point `c`. */
#[inline]
fn trail(c: u32) -> u32 {
    (c & 0x3ff) | 0xdc00
}

#[cfg(test)]
mod tests {
    use super::{Match, UCharsTrie};
    use crate::view::U16s;

    /** `units` as the little-endian bytes of a static trie. */
    fn trie(units: &[u16]) -> UCharsTrie {
        let bytes: Vec<u8> = units.iter().flat_map(|u| u.to_le_bytes()).collect();
        UCharsTrie::new(U16s(Box::leak(bytes.into_boxed_slice())))
    }

    #[test]
    fn strings_and_values_are_matched() {
        // The trie of "a"=1 and "ab"=2 as UCharsTrieBuilder writes it: a linear match of
        // "a" (0x30), an intermediate value 1 over a linear match of "b" ((1+1)<<6 | 0x30),
        // then the final value 2 (0x8002).
        let mut t = trie(&[0x30, u16::from(b'a'), 0x80 | 0x30, u16::from(b'b'), 0x8002]);
        assert_eq!(t.first_for_code_point(u32::from(b'a')), Match::Intermediate);
        assert_eq!(t.value(), 1);
        let saved = t.save_state();
        assert_eq!(t.next_for_code_point(u32::from(b'b')), Match::Final);
        assert_eq!(t.value(), 2);
        t.reset_to_state(saved);
        assert_eq!(t.next_for_code_point(u32::from(b'c')), Match::Mismatch);
        assert_eq!(t.next_for_code_point(u32::from(b'b')), Match::Mismatch);
        assert_eq!(t.first_for_code_point(u32::from(b'b')), Match::Mismatch);
        assert!(Match::NoValue.has_next() && !Match::NoValue.has_value());
        assert!(Match::Final.has_value() && !Match::Final.has_next());
    }

    #[test]
    fn a_branch_finds_its_units() {
        // A branch of "x"=7 and "y"=8: lead unit 1 (two units), "x" with the final value 7,
        // then the last unit "y" and its final value 8.
        let mut t = trie(&[1, u16::from(b'x'), 0x8007, u16::from(b'y'), 0x8008]);
        assert_eq!(t.first_for_code_point(u32::from(b'y')), Match::Final);
        assert_eq!(t.value(), 8);
        assert_eq!(t.first_for_code_point(u32::from(b'x')), Match::Final);
        assert_eq!(t.value(), 7);
        assert_eq!(t.first_for_code_point(u32::from(b'z')), Match::Mismatch);
    }
}
