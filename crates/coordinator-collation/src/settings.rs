/*!
 * Collation settings, as ICU's `CollationSettings` (`collationsettings.h`,
 * `collationsettings.cpp`) holds them: the option bits (strength, alternate handling,
 * case first, case level, backward secondary, numeric, FCD check, max variable), the
 * variable top, and the script reordering of `kr`.
 *
 * Reordering moves primary weights by their lead byte: a 256-byte table gives each lead
 * byte its new value, and a lead byte that a script boundary splits (table value 0) is
 * moved by the (limit, offset) ranges instead.
 */

use crate::ce::NO_CE_PRIMARY;
use crate::data::{CollationData, REORDER_CODE_FIRST, SCRIPT_UNKNOWN};

/** `CHECK_FCD`: bring text that is not in FCD form to NFD (`kk`). */
pub(crate) const CHECK_FCD: u32 = 1;
/** `NUMERIC`: sort digit runs by their value (`kn`). */
pub(crate) const NUMERIC: u32 = 2;
/** `SHIFTED`: variable characters are ignorable up to the quaternary level (`ka`). */
pub(crate) const SHIFTED: u32 = 4;
/** `ALTERNATE_MASK`. */
const ALTERNATE_MASK: u32 = 0xc;
/** `MAX_VARIABLE_SHIFT`, `MAX_VARIABLE_MASK`: the last variable group (`kv`). */
const MAX_VARIABLE_SHIFT: u32 = 4;
const MAX_VARIABLE_MASK: u32 = 0x70;
/** `UPPER_FIRST`, `CASE_FIRST`: `kf`. */
pub(crate) const UPPER_FIRST: u32 = 0x100;
pub(crate) const CASE_FIRST: u32 = 0x200;
const CASE_FIRST_AND_UPPER_MASK: u32 = CASE_FIRST | UPPER_FIRST;
/** `CASE_LEVEL`: `kc`. */
pub(crate) const CASE_LEVEL: u32 = 0x400;
/** `BACKWARD_SECONDARY`: French accent order (`kb`). */
pub(crate) const BACKWARD_SECONDARY: u32 = 0x800;
/** `STRENGTH_SHIFT`, `STRENGTH_MASK`: `ks`. */
const STRENGTH_SHIFT: u32 = 12;
const STRENGTH_MASK: u32 = 0xf000;

/** `UColAttributeValue` strengths. */
pub(crate) const PRIMARY: u32 = 0;
pub(crate) const SECONDARY: u32 = 1;
pub(crate) const TERTIARY: u32 = 2;
pub(crate) const QUATERNARY: u32 = 3;
pub(crate) const IDENTICAL: u32 = 15;

/** The value of `colCaseFirst` (`kf`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CaseFirst {
    /** `no`. */
    Off,
    /** `lower`. */
    Lower,
    /** `upper`. */
    Upper,
}

/** The reordering of `kr`. */
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reorder {
    /** The new lead byte per lead byte; 0 for a lead byte that `ranges` moves. */
    table: [u8; 256],
    /** Primaries from here on do not move. */
    min_high_no_reorder: u32,
    /** The (limit, offset) ranges from the first split lead byte on. */
    ranges: Vec<u32>,
    /** The reorder codes the reordering was made from. */
    codes: Vec<i32>,
}

/** The settings of a collator. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    /** The option bits. */
    pub(crate) options: u32,
    /** The last primary that is variable under `shifted`. */
    pub(crate) variable_top: u32,
    /** The reordering, if any. */
    reorder: Option<Box<Reorder>>,
}

impl Default for Settings {
    /** `CollationSettings()`: tertiary strength, max variable `punct`, nothing else. */
    fn default() -> Settings {
        Settings {
            options: (TERTIARY << STRENGTH_SHIFT) | (1 << MAX_VARIABLE_SHIFT),
            variable_top: 0,
            reorder: None,
        }
    }
}

impl Settings {
    /** The strength: [`PRIMARY`] to [`IDENTICAL`]. */
    #[inline]
    pub(crate) fn strength(&self) -> u32 {
        (self.options & STRENGTH_MASK) >> STRENGTH_SHIFT
    }

    /** Whether variable characters are shifted to the quaternary level (`ka-shifted`). */
    #[inline]
    pub(crate) fn is_shifted(&self) -> bool {
        self.options & ALTERNATE_MASK != 0
    }

    /**
     * `getTertiaryMask`: the bits of a CE's low 16 bits that are its tertiary weight,
     * with the case bits when case first is on without a case level.
     */
    #[inline]
    pub(crate) fn tertiary_mask(&self) -> u32 {
        if self.options & (CASE_LEVEL | CASE_FIRST) == CASE_FIRST {
            0xff3f
        } else {
            0x3f3f
        }
    }

    /** The max variable group: 0 `space` to 3 `currency`. */
    pub(crate) fn max_variable(&self) -> u32 {
        (self.options & MAX_VARIABLE_MASK) >> MAX_VARIABLE_SHIFT
    }

    /** Whether there is a reordering. */
    #[inline]
    pub(crate) fn has_reordering(&self) -> bool {
        self.reorder.is_some()
    }

    /** The reorder codes of the reordering. */
    fn reorder_codes(&self) -> &[i32] {
        self.reorder.as_ref().map_or(&[], |r| &r.codes)
    }

    /**
     * `reorder`: the primary `p` moved by the reordering, which must exist.
     */
    #[inline]
    pub(crate) fn reorder(&self, p: u32) -> u32 {
        let r = self.reorder.as_deref().expect("a reordering");
        let b = u32::from(r.table[(p >> 24) as usize]);
        if b != 0 || p <= NO_CE_PRIMARY {
            (b << 24) | (p & 0xff_ffff)
        } else {
            // reorderEx: a split lead byte; round up p and find its range.
            if p >= r.min_high_no_reorder {
                return p;
            }
            let q = p | 0xffff;
            let range = r
                .ranges
                .iter()
                .copied()
                .find(|&range| q < range)
                .expect("a range above every primary");
            p.wrapping_add(range << 24)
        }
    }

    /**
     * The settings of collation data with the options `options` (`IX_OPTIONS & 0xffff`)
     * and the reorder data `codes`, `ranges`, and `table`, over the settings `self` of
     * its base: the end of `CollationDataReader::read`. Settings equal to the base's stay
     * the base's; others take the data's options, the variable top of its max variable
     * group in `data`, and its reordering.
     *
     * # Errors
     *
     * Fails when `data` has no range for the max variable group, or the reordering is
     * invalid.
     */
    pub(crate) fn read_tailored(
        self,
        options: u32,
        data: &CollationData,
        base: Option<&CollationData>,
        codes: &[i32],
        ranges: &[u32],
        table: Option<&[u8]>,
    ) -> Result<Settings, String> {
        // ICU also compares the fast Latin options, which a sort key does not depend on:
        // when only those differ, its new settings equal these.
        if options == self.options && self.variable_top != 0 && codes == self.reorder_codes() {
            return Ok(self);
        }
        let mut s = self;
        s.options = options;
        s.variable_top = data.last_primary_for_group(REORDER_CODE_FIRST + s.max_variable() as i32);
        if s.variable_top == 0 {
            return Err("the collation data has no range for the max variable group".into());
        }
        if !codes.is_empty() {
            let base = base.ok_or("the root collation has reorder codes")?;
            s.alias_reordering(base, codes, ranges, table)?;
        }
        Ok(s)
    }

    /**
     * `aliasReordering`: take the reordering of collation data, its `table` and `ranges`
     * when they are complete, else make it from `codes` over `data`.
     */
    fn alias_reordering(
        &mut self,
        data: &CollationData,
        codes: &[i32],
        ranges: &[u32],
        table: Option<&[u8]>,
    ) -> Result<(), String> {
        if let Some(t) = table
            && t.len() >= 256
            && if ranges.is_empty() {
                !t[1..256].contains(&0)
            } else {
                ranges.len() >= 2
                    && ranges[0] & 0xffff == 0
                    && ranges[ranges.len() - 1] & 0xffff != 0
            }
        {
            // Drop the ranges before the first split lead byte: the table moves them.
            let first = ranges
                .iter()
                .position(|&r| r & 0xff_0000 != 0)
                .unwrap_or(ranges.len());
            let (min_high_no_reorder, rest) = if first == ranges.len() {
                (0, Vec::new())
            } else {
                (
                    ranges[ranges.len() - 1] & 0xffff_0000,
                    ranges[first..].to_vec(),
                )
            };
            let mut own = [0u8; 256];
            own.copy_from_slice(&t[..256]);
            self.reorder = Some(Box::new(Reorder {
                table: own,
                min_high_no_reorder,
                ranges: rest,
                codes: codes.to_vec(),
            }));
            return Ok(());
        }
        self.set_reordering(data, codes)
    }

    /**
     * `setReordering`: reorder the scripts and groups `codes` over `data`; none, or
     * `Zzzz` alone, turns reordering off.
     *
     * # Errors
     *
     * Fails as [`CollationData::make_reorder_ranges`] fails.
     */
    fn set_reordering(&mut self, data: &CollationData, codes: &[i32]) -> Result<(), String> {
        if codes.is_empty() || (codes.len() == 1 && codes[0] == SCRIPT_UNKNOWN) {
            self.reorder = None;
            return Ok(());
        }
        let ranges = data.make_reorder_ranges(codes, false)?;
        if ranges.is_empty() {
            self.reorder = None;
            return Ok(());
        }
        let min_high_no_reorder = ranges[ranges.len() - 1] & 0xffff_0000;
        // The lead byte table, with 0 for each lead byte a range boundary splits.
        let mut table = [0u8; 256];
        let mut b = 0usize;
        let mut first_split = None;
        for (i, &pair) in ranges.iter().enumerate() {
            let limit1 = (pair >> 24) as usize;
            while b < limit1 {
                table[b] = (b as u32).wrapping_add(pair) as u8;
                b += 1;
            }
            if pair & 0xff_0000 != 0 {
                table[limit1] = 0;
                b = limit1 + 1;
                first_split.get_or_insert(i);
            }
        }
        while b <= 0xff {
            table[b] = b as u8;
            b += 1;
        }
        let rest = first_split.map_or_else(Vec::new, |i| ranges[i..].to_vec());
        self.reorder = Some(Box::new(Reorder {
            table,
            min_high_no_reorder,
            ranges: rest,
            codes: codes.to_vec(),
        }));
        Ok(())
    }

    /**
     * `RuleBasedCollator::setReorderCodes`: reorder by `codes` (`kr`) over the collator's
     * data `data`. `Zzzz` alone means no reordering; the codes the settings have already
     * change nothing.
     *
     * # Errors
     *
     * Fails as [`CollationData::make_reorder_ranges`] fails.
     */
    pub(crate) fn set_reorder_codes(
        &mut self,
        data: &CollationData,
        codes: &[i32],
    ) -> Result<(), String> {
        let codes = if codes.len() == 1 && codes[0] == SCRIPT_UNKNOWN {
            &[][..]
        } else {
            codes
        };
        if codes == self.reorder_codes() {
            return Ok(());
        }
        self.set_reordering(data, codes)
    }

    /** `setStrength`: one of [`PRIMARY`] to [`IDENTICAL`]. */
    pub(crate) fn set_strength(&mut self, strength: u32) {
        self.options = (self.options & !STRENGTH_MASK) | (strength << STRENGTH_SHIFT);
    }

    /** `setFlag`: set or clear the option bit `bit`. */
    pub(crate) fn set_flag(&mut self, bit: u32, on: bool) {
        if on {
            self.options |= bit;
        } else {
            self.options &= !bit;
        }
    }

    /** `setCaseFirst`. */
    pub(crate) fn set_case_first(&mut self, value: CaseFirst) {
        let rest = self.options & !CASE_FIRST_AND_UPPER_MASK;
        self.options = match value {
            CaseFirst::Off => rest,
            CaseFirst::Lower => rest | CASE_FIRST,
            CaseFirst::Upper => rest | CASE_FIRST_AND_UPPER_MASK,
        };
    }

    /** `setAlternateHandling`: `shifted` or `non-ignorable`. */
    pub(crate) fn set_shifted(&mut self, shifted: bool) {
        self.options = (self.options & !ALTERNATE_MASK) | if shifted { SHIFTED } else { 0 };
    }

    /**
     * `RuleBasedCollator::setMaxVariable`: the last variable group `group` (0 `space` to
     * 3 `currency`), with the variable top from `data`. The group the settings have
     * already changes nothing.
     */
    pub(crate) fn set_max_variable(&mut self, data: &CollationData, group: u32) {
        if group == self.max_variable() {
            return;
        }
        self.variable_top = data.last_primary_for_group(REORDER_CODE_FIRST + group as i32);
        self.options = (self.options & !MAX_VARIABLE_MASK) | (group << MAX_VARIABLE_SHIFT);
    }
}
