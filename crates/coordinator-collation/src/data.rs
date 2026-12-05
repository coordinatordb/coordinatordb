/*!
 * Collation data, read in place: ICU's `CollationData` and `CollationDataReader`
 * (`collationdata.h`, `collationdatareader.cpp`), and the root collation and the
 * tailorings of the embedded blob, each read on first use.
 *
 * The data of format `UCol` 5 starts with `int32` indexes; most are byte offsets of the
 * parts (the trie, CE32s, CEs, prefix and contraction tries, the script ranges, the
 * compressible lead bytes), and `IX_OPTIONS` holds the settings. A tailoring has the
 * parts it changes and falls back to the root collation (its base) for the rest; one
 * without a trie changes only settings. The fast Latin table and the unsafe-backward set
 * are not read: they serve string comparison and backward iteration, which the crate
 * does not do, and they do not change a sort key.
 */

use std::sync::OnceLock;

use crate::blob::{Target, blob};
use crate::norm::Norm;
use crate::settings::Settings;
use crate::trie::utrie2::UTrie2;
use crate::view::{U16s, U32s, U64s, u32_at};

/** `IX_INDEXES_LENGTH` and the other indexes of `CollationDataReader`. */
const IX_INDEXES_LENGTH: usize = 0;
const IX_OPTIONS: usize = 1;
const IX_JAMO_CE32S_START: usize = 4;
const IX_REORDER_CODES_OFFSET: usize = 5;
const IX_REORDER_TABLE_OFFSET: usize = 6;
const IX_TRIE_OFFSET: usize = 7;
const IX_CES_OFFSET: usize = 9;
const IX_CE32S_OFFSET: usize = 11;
const IX_ROOT_ELEMENTS_OFFSET: usize = 12;
const IX_CONTEXTS_OFFSET: usize = 13;
const IX_UNSAFE_BWD_OFFSET: usize = 14;
const IX_SCRIPTS_OFFSET: usize = 16;
const IX_COMPRESSIBLE_BYTES_OFFSET: usize = 17;
const IX_TOTAL_SIZE: usize = 19;

/** `UCOL_REORDER_CODE_FIRST`: the first special reorder code (`space`). */
pub(crate) const REORDER_CODE_FIRST: i32 = 0x1000;
/** `UCOL_REORDER_CODE_DEFAULT`. */
const REORDER_CODE_DEFAULT: i32 = -1;
/** `USCRIPT_UNKNOWN` (`Zzzz`), also `UCOL_REORDER_CODE_NONE` and `_OTHERS`. */
pub(crate) const SCRIPT_UNKNOWN: i32 = 103;
/** `USCRIPT_LATIN`. */
const SCRIPT_LATIN: i32 = 25;
/** `MAX_NUM_SPECIAL_REORDER_CODES`. */
const MAX_NUM_SPECIAL_REORDER_CODES: i32 = 8;
/** `REORDER_RESERVED_BEFORE_LATIN` and `_AFTER_LATIN`. */
const REORDER_RESERVED_BEFORE_LATIN: i32 = REORDER_CODE_FIRST + 14;
const REORDER_RESERVED_AFTER_LATIN: i32 = REORDER_RESERVED_BEFORE_LATIN + 1;
/** `MAX_NUM_SCRIPT_RANGES`. */
const MAX_NUM_SCRIPT_RANGES: usize = 256;
/** `CollationRootElements::IX_COMMON_SEC_AND_TER_CE` and `IX_SEC_TER_BOUNDARIES`. */
const ROOT_IX_COMMON_SEC_AND_TER_CE: usize = 3;
const ROOT_IX_SEC_TER_BOUNDARIES: usize = 4;
/** `Collation::COMMON_SEC_AND_TER_CE`: the secondary and tertiary weights 05 05. */
const COMMON_SEC_AND_TER_CE: u32 = 0x0500_0500;
/** `CollationKeys::SEC_COMMON_HIGH`: the top of the compressed common secondaries. */
const SEC_COMMON_HIGH: u32 = 0x45;

/** The mappings of a collation: the root's, or a tailoring's over the root's. */
#[derive(Debug)]
pub(crate) struct CollationData {
    /** Code point to CE32. */
    pub(crate) trie: UTrie2,
    /** The CE32s of expansions and of the special CE32s that point at one. */
    pub(crate) ce32s: U32s,
    /** The CEs of expansions and of the `OFFSET_TAG` data. */
    pub(crate) ces: U64s,
    /** The prefix and contraction tries, each after its default CE32 (two units). */
    pub(crate) contexts: U16s,
    /** The 19 + 21 + 27 CE32s of the conjoining jamo L, V, and T. */
    pub(crate) jamo_ce32s: U32s,
    /** The root data of a tailoring; `None` for the root. */
    pub(crate) base: Option<&'static CollationData>,
    /** The primary lead byte of numeric collation (`kn`). */
    pub(crate) numeric_primary: u32,
    /** Per primary lead byte whether it is compressible: 256 bytes, 0 or 1. */
    compressible: &'static [u8],
    /** The number of scripts with an entry in `scripts_index`. */
    num_scripts: usize,
    /** Per script and then per special reorder group, the index of its range. */
    scripts_index: U16s,
    /** The start (lead byte and second byte) of each script range, then the limit. */
    script_starts: U16s,
    /** The NFC data. */
    pub(crate) norm: &'static Norm,
}

/** A collation: its data and its default settings. */
#[derive(Debug)]
pub(crate) struct Collation {
    /** The tailoring's own data; `None` for one that only changes settings. */
    own: Option<CollationData>,
    /** The settings of the data. */
    pub(crate) settings: Settings,
}

impl Collation {
    /** The data the collation sorts with: its own, or the root's. */
    pub(crate) fn data(&'static self) -> &'static CollationData {
        match &self.own {
            Some(d) => d,
            None => root().own.as_ref().expect("the root collation has data"),
        }
    }
}

/**
 * The NFC data, read on first use.
 *
 * # Panics
 *
 * Panics if the embedded NFC data is malformed, which the crate's tests rule out.
 */
pub(crate) fn norm() -> &'static Norm {
    static NORM: OnceLock<Norm> = OnceLock::new();
    NORM.get_or_init(|| {
        Norm::new(blob().nfc).unwrap_or_else(|e| panic!("the embedded NFC data: {e}"))
    })
}

/**
 * The root collation, read on first use.
 *
 * # Panics
 *
 * Panics if the embedded root collation is malformed, which the crate's tests rule out.
 */
pub(crate) fn root() -> &'static Collation {
    static ROOT: OnceLock<Collation> = OnceLock::new();
    ROOT.get_or_init(|| {
        read(blob().root, None).unwrap_or_else(|e| panic!("the embedded root collation: {e}"))
    })
}

/**
 * The collation `target` opens: the root, or a tailoring read on first use.
 *
 * # Errors
 *
 * Fails for [`Target::NoData`], which ICU fails to open, and for a tailoring that is
 * malformed, which the crate's tests rule out.
 */
pub(crate) fn collation(target: Target) -> Result<&'static Collation, String> {
    /** A tailoring, read the first time a collator asks for it. */
    type Cell = OnceLock<Result<Collation, String>>;
    static TAILORINGS: OnceLock<Box<[Cell]>> = OnceLock::new();
    match target {
        Target::Root => Ok(root()),
        Target::NoData => Err("the collation type has no data".into()),
        Target::Tailoring(i) => {
            let cells = TAILORINGS.get_or_init(|| {
                (0..blob().tailoring_count())
                    .map(|_| OnceLock::new())
                    .collect()
            });
            cells[i]
                .get_or_init(|| read(blob().tailoring(i), Some(root())))
                .as_ref()
                .map_err(Clone::clone)
        }
    }
}

/**
 * `CollationDataReader::read`: the collation in `bytes` (collation data without its data
 * header), a tailoring over `base` or, with `None`, the root collation.
 *
 * # Errors
 *
 * Fails, as ICU does, when the indexes or a part lie outside `bytes`, a tailoring has
 * parts without a trie, the root has no trie, no jamo CE32s, or no compressible bytes,
 * the script ranges are malformed, or a tailoring's numeric primary differs from its
 * base's.
 */
fn read(bytes: &'static [u8], base: Option<&'static Collation>) -> Result<Collation, String> {
    let index = |i: usize| {
        u32_at(bytes, 4 * i)
            .map(|v| v as i32)
            .ok_or("the collation data is cut short")
    };
    let indexes_length = index(IX_INDEXES_LENGTH)? as usize;
    if indexes_length < 2 || bytes.len() < 4 * indexes_length {
        return Err("the collation data has too few indexes".into());
    }
    let get_index = |i: usize| -> i32 {
        if i < indexes_length {
            index(i).unwrap_or(-1)
        } else {
            -1
        }
    };
    let total = if indexes_length > IX_TOTAL_SIZE {
        get_index(IX_TOTAL_SIZE)
    } else if indexes_length > IX_REORDER_CODES_OFFSET {
        get_index(indexes_length - 1)
    } else {
        0
    };
    if bytes.len() < total.max(0) as usize {
        return Err("the collation data is shorter than its indexes say".into());
    }
    // The part between the offsets of index i and i + 1, when it has at least `min` bytes.
    let part = |i: usize, min: i32| -> Result<Option<&'static [u8]>, String> {
        let offset = get_index(i);
        let length = get_index(i + 1) - offset;
        if length < min {
            return Ok(None);
        }
        bytes
            .get(offset as usize..(offset + length) as usize)
            .map(Some)
            .ok_or_else(|| format!("part {i} lies past the data"))
    };
    let options = get_index(IX_OPTIONS) as u32;
    let base_data = base.map(|b| b.data());

    let mut reorder_codes: Vec<i32> = Vec::new();
    let mut reorder_ranges: Vec<u32> = Vec::new();
    if let Some(p) = part(IX_REORDER_CODES_OFFSET, 4)? {
        if base_data.is_none() {
            return Err("the root collation has reorder codes".into());
        }
        let all: Vec<u32> = U32s(p).iter().collect();
        // The ranges are the trailing entries with a limit in their upper 16 bits.
        let ranges = all
            .iter()
            .rev()
            .take_while(|&&v| v & 0xffff_0000 != 0)
            .count();
        reorder_codes = all[..all.len() - ranges]
            .iter()
            .map(|&v| v as i32)
            .collect();
        reorder_ranges = all[all.len() - ranges..].to_vec();
    }
    let reorder_table = part(IX_REORDER_TABLE_OFFSET, 256)?;
    if reorder_table.is_some() && reorder_codes.is_empty() {
        return Err("the collation data has a reorder table without reorder codes".into());
    }
    if let Some(b) = base_data
        && b.numeric_primary != options & 0xff00_0000
    {
        return Err("the tailoring's numeric primary differs from the root's".into());
    }

    let own = match part(IX_TRIE_OFFSET, 8)? {
        Some(trie_bytes) => {
            let (trie, _) = UTrie2::new(trie_bytes)?;
            let ces = part(IX_CES_OFFSET, 8)?.map(U64s).unwrap_or_default();
            let ce32s = part(IX_CE32S_OFFSET, 4)?.map(U32s).unwrap_or_default();
            let jamo_start = get_index(IX_JAMO_CE32S_START);
            let jamo_ce32s = if jamo_start >= 0 {
                if ce32s.len() < jamo_start as usize + 19 + 21 + 27 {
                    return Err("the jamo CE32s lie past the CE32s".into());
                }
                ce32s.from(jamo_start as usize)
            } else if let Some(b) = base_data {
                b.jamo_ce32s
            } else {
                return Err("the root collation has no jamo CE32s".into());
            };
            if let Some(p) = part(IX_ROOT_ELEMENTS_OFFSET, 4)? {
                // Only the root has them; a sort key needs only that its secondaries
                // stay clear of the compressed common secondaries.
                let elements = U32s(p);
                if elements.len() <= ROOT_IX_SEC_TER_BOUNDARIES
                    || elements.get(ROOT_IX_COMMON_SEC_AND_TER_CE) != COMMON_SEC_AND_TER_CE
                    || elements.get(ROOT_IX_SEC_TER_BOUNDARIES) >> 24 < SEC_COMMON_HIGH
                {
                    return Err("the root elements are malformed".into());
                }
            }
            let contexts = part(IX_CONTEXTS_OFFSET, 2)?.map(U16s).unwrap_or_default();
            let (num_scripts, scripts_index, script_starts) = match part(IX_SCRIPTS_OFFSET, 2)? {
                Some(p) => {
                    let scripts = U16s(p);
                    let num_scripts = usize::from(scripts.get(0));
                    let starts_length = scripts.len().saturating_sub(1 + num_scripts + 16);
                    if starts_length <= 2 || starts_length > MAX_NUM_SCRIPT_RANGES {
                        return Err("the script ranges are malformed".into());
                    }
                    let index = U16s(&p[2..2 * (1 + num_scripts + 16)]);
                    let starts = scripts.from(1 + num_scripts + 16);
                    if starts.get(0) != 0
                        || starts.get(1) != 0x300
                        || starts.get(starts_length - 1) != 0xff00
                    {
                        return Err("the script ranges are malformed".into());
                    }
                    (num_scripts, index, starts)
                }
                None => match base_data {
                    Some(b) => (b.num_scripts, b.scripts_index, b.script_starts),
                    None => (0, U16s::default(), U16s::default()),
                },
            };
            let compressible = match part(IX_COMPRESSIBLE_BYTES_OFFSET, 256)? {
                Some(p) => &p[..256],
                None => match base_data {
                    Some(b) => b.compressible,
                    None => return Err("the root collation has no compressible bytes".into()),
                },
            };
            Some(CollationData {
                trie,
                ce32s,
                ces,
                contexts,
                jamo_ce32s,
                base: base_data,
                numeric_primary: options & 0xff00_0000,
                compressible,
                num_scripts,
                scripts_index,
                script_starts,
                norm: norm(),
            })
        }
        None if base_data.is_some() => {
            // Only the settings are tailored: any part of the mappings is an error.
            let parts = [
                (IX_CES_OFFSET, 8),
                (IX_CE32S_OFFSET, 4),
                (IX_ROOT_ELEMENTS_OFFSET, 4),
                (IX_CONTEXTS_OFFSET, 2),
                (IX_UNSAFE_BWD_OFFSET, 2),
                (IX_SCRIPTS_OFFSET, 2),
                (IX_COMPRESSIBLE_BYTES_OFFSET, 256),
            ];
            for (i, min) in parts {
                if part(i, min)?.is_some() {
                    return Err("the tailoring has mappings without a trie".into());
                }
            }
            if get_index(IX_JAMO_CE32S_START) >= 0 {
                return Err("the tailoring has jamo CE32s without a trie".into());
            }
            None
        }
        None => return Err("the root collation has no trie".into()),
    };

    let data: &CollationData = match (&own, base_data) {
        (Some(d), _) => d,
        (None, Some(b)) => b,
        (None, None) => unreachable!("the root has its own data"),
    };
    let defaults = base.map_or_else(Settings::default, |b| b.settings.clone());
    let settings = defaults.read_tailored(
        options & 0xffff,
        data,
        base_data,
        &reorder_codes,
        &reorder_ranges,
        reorder_table,
    )?;
    Ok(Collation { own, settings })
}

impl CollationData {
    /** `getCE32`: the CE32 of the code point `c`. */
    #[inline(always)]
    pub(crate) fn ce32(&self, c: u32) -> u32 {
        self.trie.get(c)
    }

    /** `isCompressibleLeadByte`. */
    #[inline(always)]
    pub(crate) fn is_compressible_lead_byte(&self, b: u32) -> bool {
        self.compressible[b as usize] != 0
    }

    /** `getCEFromOffsetCE32`: the CE of `c` from its `OFFSET_TAG` CE32. */
    pub(crate) fn ce_from_offset_ce32(&self, c: u32, ce32: u32) -> u64 {
        let data_ce = self.ces.get(crate::ce::index(ce32));
        crate::ce::from_primary(crate::ce::primary_for_offset_data(c, data_ce))
    }

    /** `getScriptIndex`: the index of the range of a script or a special reorder group; 0 for none. */
    fn script_index(&self, script: i32) -> usize {
        let i = if script < 0 {
            return 0;
        } else if (script as usize) < self.num_scripts {
            script as usize
        } else if script < REORDER_CODE_FIRST {
            return 0;
        } else if script - REORDER_CODE_FIRST < MAX_NUM_SPECIAL_REORDER_CODES {
            self.num_scripts + (script - REORDER_CODE_FIRST) as usize
        } else {
            return 0;
        };
        usize::from(self.scripts_index.get(i))
    }

    /**
     * `getLastPrimaryForGroup`: the last primary of the special reorder group `group`
     * (`space` to `currency`), the variable top of `kv`; 0 for no such group.
     */
    pub(crate) fn last_primary_for_group(&self, group: i32) -> u32 {
        match self.script_index(group) {
            0 => 0,
            i => (u32::from(self.script_starts.get(i + 1)) << 16) - 1,
        }
    }

    /**
     * `makeReorderRanges`: the (limit, offset) pairs that move the primary lead bytes of
     * the scripts and groups `reorder` (`kr`), each `limit << 16 | offset as u16`.
     *
     * # Errors
     *
     * Fails, as ICU does, when a script or group is given twice (or two that share a
     * range, `hira-kana`), `Zzzz` is given twice or `default` at all, or the scripts
     * need more lead bytes than there are.
     *
     * # Examples
     *
     * ```ignore
     * let ranges = data.make_reorder_ranges(&[14, 25], false)?; // grek-latn
     * ```
     */
    pub(crate) fn make_reorder_ranges(
        &self,
        reorder: &[i32],
        latin_must_move: bool,
    ) -> Result<Vec<u32>, String> {
        let mut ranges = Vec::new();
        let mut length = reorder.len();
        if length == 0 || (length == 1 && reorder[0] == SCRIPT_UNKNOWN) {
            return Ok(ranges);
        }
        let starts_length = self.script_starts.len();
        let start_at = |i: usize| i32::from(self.script_starts.get(i));
        // The new lead byte of each script range; 0xff for "don't care".
        let mut table = [0u8; MAX_NUM_SCRIPT_RANGES];
        for reserved in [REORDER_RESERVED_BEFORE_LATIN, REORDER_RESERVED_AFTER_LATIN] {
            let i = usize::from(
                self.scripts_index
                    .get(self.num_scripts + (reserved - REORDER_CODE_FIRST) as usize),
            );
            if i != 0 {
                table[i] = 0xff;
            }
        }
        // The special low and high lead bytes never move.
        let mut low_start = start_at(1);
        let mut high_limit = start_at(starts_length - 1);

        let mut specials = 0u32;
        for &code in reorder {
            let r = code - REORDER_CODE_FIRST;
            if (0..MAX_NUM_SPECIAL_REORDER_CODES).contains(&r) {
                specials |= 1 << r;
            }
        }
        // Start with the special groups that are not in the list.
        for i in 0..MAX_NUM_SPECIAL_REORDER_CODES as usize {
            let index = usize::from(self.scripts_index.get(self.num_scripts + i));
            if index != 0 && specials & (1 << i) == 0 {
                low_start = self.add_low_script_range(&mut table, index, low_start);
            }
        }
        // Skip the reserved range before Latin if Latin comes first, so it need not move.
        let mut skipped_reserved = 0;
        if specials == 0 && reorder[0] == SCRIPT_LATIN && !latin_must_move {
            let start = start_at(usize::from(self.scripts_index.get(SCRIPT_LATIN as usize)));
            skipped_reserved = start - low_start;
            low_start = start;
        }
        // The listed scripts, from the bottom of the primary range.
        let mut has_reorder_to_end = false;
        let mut i = 0;
        while i < length {
            let script = reorder[i];
            i += 1;
            if script == SCRIPT_UNKNOWN {
                // The scripts after Zzzz go to the top.
                has_reorder_to_end = true;
                while i < length {
                    length -= 1;
                    let script = reorder[length];
                    if script == SCRIPT_UNKNOWN || script == REORDER_CODE_DEFAULT {
                        return Err("Zzzz is given twice".into());
                    }
                    let index = self.script_index(script);
                    if index == 0 {
                        continue;
                    }
                    if table[index] != 0 {
                        return Err("a script is given twice".into());
                    }
                    high_limit = self.add_high_script_range(&mut table, index, high_limit);
                }
                break;
            }
            if script == REORDER_CODE_DEFAULT {
                return Err("default is not a script".into());
            }
            let index = self.script_index(script);
            if index == 0 {
                continue;
            }
            if table[index] != 0 {
                return Err("a script is given twice".into());
            }
            low_start = self.add_low_script_range(&mut table, index, low_start);
        }
        // The other scripts in the middle.
        for i in 1..starts_length - 1 {
            if table[i] != 0 {
                continue;
            }
            let start = start_at(i);
            if !has_reorder_to_end && start > low_start {
                // This script need not move.
                low_start = start;
            }
            low_start = self.add_low_script_range(&mut table, i, low_start);
        }
        if low_start > high_limit {
            if low_start - (skipped_reserved & 0xff00) <= high_limit {
                // Try again without skipping the reserved range before Latin.
                return self.make_reorder_ranges(reorder, true);
            }
            return Err("the scripts need more primary lead bytes than there are".into());
        }
        // The lead bytes as (limit, offset) pairs.
        let mut offset = 0i32;
        let mut i = 1;
        loop {
            let mut next_offset = offset;
            while i < starts_length - 1 {
                let new_lead_byte = i32::from(table[i]);
                if new_lead_byte != 0xff {
                    next_offset = new_lead_byte - (start_at(i) >> 8);
                    if next_offset != offset {
                        break;
                    }
                }
                i += 1;
            }
            if offset != 0 || i < starts_length - 1 {
                ranges.push(((start_at(i) as u32) << 16) | (offset as u32 & 0xffff));
            }
            if i == starts_length - 1 {
                break;
            }
            offset = next_offset;
            i += 1;
        }
        Ok(ranges)
    }

    /** `addLowScriptRange`. */
    fn add_low_script_range(&self, table: &mut [u8], index: usize, low_start: i32) -> i32 {
        let start = i32::from(self.script_starts.get(index));
        let mut low_start = low_start;
        if start & 0xff < low_start & 0xff {
            low_start += 0x100;
        }
        table[index] = (low_start >> 8) as u8;
        let limit = i32::from(self.script_starts.get(index + 1));
        ((low_start & 0xff00) + ((limit & 0xff00) - (start & 0xff00))) | (limit & 0xff)
    }

    /** `addHighScriptRange`. */
    fn add_high_script_range(&self, table: &mut [u8], index: usize, high_limit: i32) -> i32 {
        let limit = i32::from(self.script_starts.get(index + 1));
        let mut high_limit = high_limit;
        if limit & 0xff > high_limit & 0xff {
            high_limit -= 0x100;
        }
        let start = i32::from(self.script_starts.get(index));
        high_limit =
            ((high_limit & 0xff00) - ((limit & 0xff00) - (start & 0xff00))) | (start & 0xff);
        table[index] = (high_limit >> 8) as u8;
        high_limit
    }
}

#[cfg(test)]
mod tests {
    use super::{CollationData, REORDER_CODE_FIRST, collation, root};
    use crate::blob::{Target, blob};
    use crate::ce::{self, FALLBACK_CE32, FFFD_CE32};

    /** Every collation of the blob: the root and each tailoring. */
    fn collations() -> Vec<&'static super::Collation> {
        let mut all = vec![root()];
        for i in 0..blob().tailoring_count() {
            all.push(
                collation(Target::Tailoring(i)).unwrap_or_else(|e| panic!("tailoring {i}: {e}")),
            );
        }
        all
    }

    /**
     * Check that the CE32 `ce32` of `data` has a tag the runtime reads and that what it
     * points at lies inside the data, the default CE32s of contexts too.
     */
    fn check_ce32(data: &CollationData, c: u32, ce32: u32, is_root: bool) {
        if !ce::is_special(ce32) {
            return;
        }
        let at = ce::index(ce32);
        match ce::tag(ce32) {
            // The fallback CE32 is the only one with tag 0, and the root has none.
            0 => assert!(ce32 == FALLBACK_CE32 && !is_root, "U+{c:04X}: {ce32:08x}"),
            1 | 2 | 4 | 11 | 12 | 15 => {}
            5 => assert!(
                at + ce::length(ce32).max(1) <= data.ce32s.len(),
                "U+{c:04X}: {ce32:08x}"
            ),
            6 => assert!(
                at + ce::length(ce32).max(1) <= data.ces.len(),
                "U+{c:04X}: {ce32:08x}"
            ),
            8 | 9 => {
                assert!(at + 2 <= data.contexts.len(), "U+{c:04X}: {ce32:08x}");
                let default =
                    (u32::from(data.contexts.get(at)) << 16) | u32::from(data.contexts.get(at + 1));
                check_ce32(data, c, default, is_root);
            }
            10 => assert!(at < data.ce32s.len(), "U+{c:04X}: {ce32:08x}"),
            14 => assert!(at < data.ces.len(), "U+{c:04X}: {ce32:08x}"),
            tag => panic!("U+{c:04X}: {ce32:08x} has tag {tag}"),
        }
    }

    #[test]
    fn every_code_point_reads_valid_ce32s() {
        for (n, collation) in collations().into_iter().enumerate() {
            let data = collation.data();
            // The root's every code point; a tailoring's up to the SIP, past which no
            // locale tailors.
            let end = if n == 0 { 0x110000 } else { 0x30000 };
            for c in (0..end).filter(|c| !(0xd800..0xe000).contains(c)) {
                check_ce32(data, c, data.ce32(c), data.base.is_none());
            }
            for i in 0..19 + 21 + 27 {
                check_ce32(data, 0x1100, data.jamo_ce32s.get(i), data.base.is_none());
            }
        }
    }

    #[test]
    fn u_fffd_sorts_as_bytes_that_are_not_utf8() {
        // ICU gives ill-formed UTF-8 the CE32 FFFD_CE32 and U+FFFD its trie value: they
        // agree in every collation, so text may be read with U+FFFD in place.
        assert_eq!(root().data().ce32(0xfffd), FFFD_CE32);
        for collation in collations() {
            assert!(matches!(
                collation.data().ce32(0xfffd),
                FFFD_CE32 | FALLBACK_CE32
            ));
        }
    }

    #[test]
    fn the_variable_top_is_the_one_of_the_data() {
        // The settings of a tailoring that tailors no settings are its base's; that is
        // right only when its data has the base's variable top.
        for collation in collations() {
            let settings = &collation.settings;
            let top = collation
                .data()
                .last_primary_for_group(REORDER_CODE_FIRST + settings.max_variable() as i32);
            assert_ne!(top, 0);
            assert_eq!(settings.variable_top, top);
        }
    }

    #[test]
    fn reorder_ranges_are_made_as_icu_makes_them() {
        let data = root().data();
        // grek-latn: Greek moves below Latin, which moves up past it.
        let ranges = data.make_reorder_ranges(&[14, 25], false).unwrap();
        assert!(!ranges.is_empty());
        assert!(data.make_reorder_ranges(&[25, 25], false).is_err());
        // Hiragana and Katakana share a range.
        assert!(data.make_reorder_ranges(&[20, 22], false).is_err());
        assert!(data.make_reorder_ranges(&[103, 14, 103], false).is_err());
        // Zzzz alone and nothing are no reordering.
        assert!(data.make_reorder_ranges(&[103], false).unwrap().is_empty());
        assert!(data.make_reorder_ranges(&[], false).unwrap().is_empty());
    }
}
