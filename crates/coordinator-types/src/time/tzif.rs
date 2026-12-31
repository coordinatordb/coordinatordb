/*!
 * Reading time-zone rules: the TZif files of the IANA database (RFC 8536) and the
 * POSIX `TZ` rule string a TZif file ends with.
 *
 * A TZif file lists the instants where a zone's UTC offset changes and, in its footer,
 * a POSIX rule (`CET-1CEST,M3.5.0,M10.5.0/3`) that continues the list past the last
 * explicit transition. [`parse_tzif`] keeps both; [`ZoneRules`] then answers offset
 * queries from the explicit list and from transitions it generates from the rule, so
 * a lookup is one binary search whatever the year.
 */

use std::fmt;

use super::calendar::{SECONDS_PER_DAY, days_from_civil, days_in_month, iso_weekday};

/** The last year transitions are generated for from a POSIX rule; later instants evaluate the rule directly. */
const GENERATE_THROUGH_YEAR: i32 = 2300;

/**
 * The error of reading zone rules: the bytes are not a TZif file, the file is cut
 * short, or its footer is not a POSIX rule this reader understands. The caller turns
 * it into `UNKNOWN_TIMEZONE` for the zone name it was loading.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TzifError(pub &'static str);

impl fmt::Display for TzifError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

/**
 * The UTC offsets of one zone over time.
 *
 * `transitions[i]` is the UTC instant (seconds since the epoch) from which
 * `offsets[i]` (seconds east of UTC) applies; before the first transition the offset
 * is `initial`. `thresholds[i]` is the same instant as a wall-clock time in the offset
 * that applied before it, which is how a local time is mapped back to UTC (see
 * [`ZoneRules::local_to_utc`]).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::ZoneRules;
 *
 * let berlin = ZoneRules::from_posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
 * assert_eq!(berlin.offset_at(1_704_067_200), 3600); // 2024-01-01 00:00:00 UTC
 * assert_eq!(berlin.offset_at(1_719_792_000), 7200); // 2024-07-01 00:00:00 UTC
 * ```
 */
#[derive(Debug, Clone, PartialEq)]
pub struct ZoneRules {
    initial: i32,
    offset_bounds: (i32, i32),
    transitions: Box<[i64]>,
    offsets: Box<[i32]>,
    thresholds: Box<[i64]>,
    rule: Option<PosixRule>,
}

impl ZoneRules {
    /** Bounds every offset that either conversion direction can use, including future rules. */
    pub fn offset_bounds(&self) -> (i64, i64) {
        (
            i64::from(self.offset_bounds.0),
            i64::from(self.offset_bounds.1),
        )
    }

    /** A zone whose offset never changes. */
    pub fn fixed(offset: i32) -> ZoneRules {
        ZoneRules {
            initial: offset,
            offset_bounds: (offset, offset),
            transitions: Box::new([]),
            offsets: Box::new([]),
            thresholds: Box::new([]),
            rule: None,
        }
    }

    /**
     * The rules of a POSIX `TZ` string alone, as if a TZif file had no explicit
     * transitions.
     *
     * # Errors
     *
     * [`TzifError`] when the string is not a POSIX rule.
     */
    pub fn from_posix(rule: &str) -> Result<ZoneRules, TzifError> {
        let rule = PosixRule::parse(rule.as_bytes())?;
        let initial = rule
            .transitions_in(1900)
            .first()
            .map_or(rule.std_offset, |&(t, _)| {
                rule.offset_at(t.saturating_sub(1))
            });
        Ok(ZoneRules::build(initial, Vec::new(), Some(rule)))
    }

    /**
     * Assemble the rules from explicit transitions and an optional footer rule,
     * generating the rule's transitions after the last explicit one through
     * [`GENERATE_THROUGH_YEAR`].
     */
    fn build(initial: i32, mut changes: Vec<(i64, i32)>, rule: Option<PosixRule>) -> ZoneRules {
        if let Some(rule) = &rule {
            let after = changes.last().map_or(i64::MIN, |c| c.0);
            let first_year = match changes.last() {
                Some(&(t, off)) => year_of(t.saturating_add(i64::from(off)))
                    .saturating_sub(1)
                    .clamp(1800, GENERATE_THROUGH_YEAR + 1),
                None => 1900,
            };
            // Generate through `GENERATE_THROUGH_YEAR + 1` so an early-January
            // transition of year `GENERATE_THROUGH_YEAR + 1` whose UTC or local
            // threshold falls in late December of `GENERATE_THROUGH_YEAR` (via positive
            // UTC offset or negative RFC 8536 transition time) is present before the
            // `year > GENERATE_THROUGH_YEAR` dynamic fallback takes over.
            let mut generated = Vec::new();
            for year in first_year..=GENERATE_THROUGH_YEAR + 1 {
                for change in rule.transitions_in(year) {
                    if change.0 > after {
                        generated.push(change);
                    }
                }
            }
            // Negative or >24h RFC 8536 transition times can place a transition in an
            // adjacent calendar year; sort generated entries to preserve binary-search order.
            generated.sort_by_key(|c| c.0);
            changes.extend(generated);
        }
        // Drop no-op entries so every transition is a real change of offset; the
        // thresholds below assume consecutive offsets differ.
        let mut transitions = Vec::with_capacity(changes.len());
        let mut offsets = Vec::with_capacity(changes.len());
        let mut thresholds = Vec::with_capacity(changes.len());
        let mut previous = initial;
        for (t, off) in changes {
            if off == previous {
                continue;
            }
            transitions.push(t);
            offsets.push(off);
            thresholds.push(t.saturating_add(i64::from(previous)));
            previous = off;
        }
        let mut offset_bounds = (initial, initial);
        for &offset in offsets.iter().chain(rule.iter().flat_map(|r| {
            std::iter::once(&r.std_offset).chain(r.dst.iter().map(|dst| &dst.offset))
        })) {
            offset_bounds.0 = offset_bounds.0.min(offset);
            offset_bounds.1 = offset_bounds.1.max(offset);
        }
        ZoneRules {
            initial,
            offset_bounds,
            transitions: transitions.into(),
            offsets: offsets.into(),
            thresholds: thresholds.into(),
            rule: rule.filter(|r| r.dst.is_some()),
        }
    }

    /**
     * The offset (seconds east of UTC) in effect at the UTC instant `utc`.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::time::ZoneRules;
     *
     * assert_eq!(ZoneRules::fixed(-18_000).offset_at(0), -18_000);
     * ```
     */
    pub fn offset_at(&self, utc: i64) -> i32 {
        let n = self.transitions.partition_point(|&t| t <= utc);
        if n == self.transitions.len()
            && let Some(rule) = &self.rule
            && year_of(utc) > GENERATE_THROUGH_YEAR
        {
            return rule.offset_at(utc);
        }
        if n == 0 {
            self.initial
        } else {
            self.offsets[n - 1]
        }
    }

    /**
     * The UTC instant of the wall-clock time `local` (seconds since the epoch as if
     * the local calendar were UTC).
     *
     * A wall-clock time inside a gap (spring forward) or an overlap (fall back) has no
     * single answer. The rule matches the engine: a transition counts once the local
     * time reaches the transition instant read in the old offset, and from then on the
     * new offset applies. So `02:30` inside a one-hour gap maps to `01:30` of the old
     * offset's reading of the instant, and `02:30` inside an overlap maps to its first
     * occurrence.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::time::ZoneRules;
     *
     * let berlin = ZoneRules::from_posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
     * // 2024-03-31 02:30:00 does not exist in Berlin; it maps to 00:30:00 UTC.
     * assert_eq!(berlin.local_to_utc(1_711_852_200), 1_711_845_000);
     * // 2024-10-27 02:30:00 happens twice; the first occurrence is 00:30:00 UTC.
     * assert_eq!(berlin.local_to_utc(1_729_996_200), 1_729_989_000);
     * ```
     */
    pub fn local_to_utc(&self, local: i64) -> i64 {
        let n = self.thresholds.partition_point(|&t| t <= local);
        if n == self.thresholds.len()
            && let Some(rule) = &self.rule
            && year_of(local) > GENERATE_THROUGH_YEAR
        {
            return rule.local_to_utc(local);
        }
        let offset = if n == 0 {
            self.initial
        } else {
            self.offsets[n - 1]
        };
        local.saturating_sub(offset as i64)
    }
}

/** The calendar year of the UTC instant `t`. */
fn year_of(t: i64) -> i32 {
    super::calendar::CivilDate::from_days(t.div_euclid(SECONDS_PER_DAY)).year
}

/**
 * Parse a TZif file (version 1, 2, 3, or 4) into its rules.
 *
 * Version 1 files hold 32-bit data only; later versions repeat the data with 64-bit
 * times, which is what is read, and end with the POSIX footer.
 *
 * # Errors
 *
 * [`TzifError`] when the magic is wrong, the file is cut short, a transition names a
 * missing local-time type, or the footer is not a POSIX rule.
 *
 * # Examples
 *
 * ```no_run
 * use coordinator_types::time::parse_tzif;
 *
 * let bytes = std::fs::read("/usr/share/zoneinfo/Europe/Berlin").unwrap();
 * let rules = parse_tzif(&bytes).unwrap();
 * assert_eq!(rules.offset_at(1_719_792_000), 7200);
 * ```
 */
pub fn parse_tzif(bytes: &[u8]) -> Result<ZoneRules, TzifError> {
    let mut r = Reader { bytes, pos: 0 };
    let header = r.header()?;
    if header.version == 0 {
        let data = r.block(&header, 4)?;
        return Ok(ZoneRules::build(data.initial, data.changes, None));
    }
    r.skip_block(&header, 4)?;
    let header = r.header()?;
    let data = r.block(&header, 8)?;
    let rule = r.footer()?;
    Ok(ZoneRules::build(data.initial, data.changes, rule))
}

struct Header {
    version: u8,
    isutcnt: usize,
    isstdcnt: usize,
    leapcnt: usize,
    timecnt: usize,
    typecnt: usize,
    charcnt: usize,
}

struct Block {
    initial: i32,
    changes: Vec<(i64, i32)>,
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], TzifError> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.bytes.len())
            .ok_or(TzifError("truncated TZif file"))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u32(&mut self) -> Result<u32, TzifError> {
        let raw: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| TzifError("truncated TZif file"))?;
        Ok(u32::from_be_bytes(raw))
    }

    fn header(&mut self) -> Result<Header, TzifError> {
        if self.take(4)? != b"TZif" {
            return Err(TzifError("not a TZif file"));
        }
        let version = match self.take(1)?[0] {
            0 => 0,
            v @ b'2'..=b'9' => v - b'0',
            _ => return Err(TzifError("unknown TZif version")),
        };
        self.take(15)?;
        let mut counts = [0usize; 6];
        for c in &mut counts {
            *c = self.u32()? as usize;
        }
        let [isutcnt, isstdcnt, leapcnt, timecnt, typecnt, charcnt] = counts;
        if typecnt == 0 {
            return Err(TzifError("TZif file has no local time types"));
        }
        Ok(Header {
            version,
            isutcnt,
            isstdcnt,
            leapcnt,
            timecnt,
            typecnt,
            charcnt,
        })
    }

    fn block_len(h: &Header, time_size: usize) -> Option<usize> {
        let mut total = h.timecnt.checked_mul(time_size + 1)?;
        total = total.checked_add(h.typecnt.checked_mul(6)?)?;
        total = total.checked_add(h.charcnt)?;
        total = total.checked_add(h.leapcnt.checked_mul(time_size + 4)?)?;
        total = total.checked_add(h.isstdcnt)?;
        total.checked_add(h.isutcnt)
    }

    fn skip_block(&mut self, h: &Header, time_size: usize) -> Result<(), TzifError> {
        let len = Self::block_len(h, time_size).ok_or(TzifError("truncated TZif file"))?;
        self.take(len).map(|_| ())
    }

    fn block(&mut self, h: &Header, time_size: usize) -> Result<Block, TzifError> {
        let time_bytes = h
            .timecnt
            .checked_mul(time_size)
            .ok_or(TzifError("truncated TZif file"))?;
        let type_bytes = h
            .typecnt
            .checked_mul(6)
            .ok_or(TzifError("truncated TZif file"))?;
        let tail_bytes = h
            .leapcnt
            .checked_mul(time_size + 4)
            .and_then(|n| n.checked_add(h.charcnt))
            .and_then(|n| n.checked_add(h.isstdcnt))
            .and_then(|n| n.checked_add(h.isutcnt))
            .ok_or(TzifError("truncated TZif file"))?;
        let times = self.take(time_bytes)?;
        let indexes = self.take(h.timecnt)?;
        let types = self.take(type_bytes)?;
        self.take(tail_bytes)?;
        let utoff = |i: usize| -> Result<i32, TzifError> {
            let raw: [u8; 4] = types
                .get(i * 6..i * 6 + 4)
                .and_then(|s| s.try_into().ok())
                .ok_or(TzifError("truncated TZif file"))?;
            Ok(i32::from_be_bytes(raw))
        };
        let mut changes = Vec::with_capacity(h.timecnt);
        for i in 0..h.timecnt {
            let raw = &times[i * time_size..(i + 1) * time_size];
            let t = if time_size == 8 {
                let bytes: [u8; 8] = raw
                    .try_into()
                    .map_err(|_| TzifError("truncated TZif file"))?;
                i64::from_be_bytes(bytes)
            } else {
                let bytes: [u8; 4] = raw
                    .try_into()
                    .map_err(|_| TzifError("truncated TZif file"))?;
                i32::from_be_bytes(bytes) as i64
            };
            let index = indexes[i] as usize;
            if index >= h.typecnt {
                return Err(TzifError("TZif transition names a missing local time type"));
            }
            changes.push((t, utoff(index)?));
        }
        // RFC 8536: local time before the first transition is the first time type.
        Ok(Block {
            initial: utoff(0)?,
            changes,
        })
    }

    fn footer(&mut self) -> Result<Option<PosixRule>, TzifError> {
        let rest = &self.bytes[self.pos..];
        let Some(body) = rest.strip_prefix(b"\n") else {
            return Ok(None);
        };
        let end = body
            .iter()
            .position(|&b| b == b'\n')
            .ok_or(TzifError("TZif footer is not terminated"))?;
        let text = &body[..end];
        if text.is_empty() {
            return Ok(None);
        }
        PosixRule::parse(text).map(Some)
    }
}

/**
 * A POSIX `TZ` rule: a standard offset and, for zones with daylight saving time, the
 * daylight offset with the dates it starts and ends.
 */
#[derive(Debug, Clone, PartialEq)]
struct PosixRule {
    /** Standard offset, seconds east of UTC. */
    std_offset: i32,
    dst: Option<DstRule>,
}

#[derive(Debug, Clone, PartialEq)]
struct DstRule {
    /** Daylight offset, seconds east of UTC. */
    offset: i32,
    /** The day DST starts and the wall-clock time (in standard time) it starts at. */
    start: (DayRule, i32),
    /** The day DST ends and the wall-clock time (in daylight time) it ends at. */
    end: (DayRule, i32),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum DayRule {
    /** `Jn`: day 1..=365, February 29 never counted. */
    Julian1(u16),
    /** `n`: day 0..=365, February 29 counted in leap years. */
    Julian0(u16),
    /** `Mm.w.d`: day `d` (0 = Sunday) of week `w` (5 = last) of month `m`. */
    MonthWeekDay(u8, u8, u8),
}

impl DayRule {
    /** The day number (days since 1970-01-01) this rule names in `year`. */
    fn day_in(self, year: i32) -> i64 {
        let y = year as i64;
        match self {
            DayRule::Julian1(n) => {
                let mut d = days_from_civil(y, 1, 1) + n as i64 - 1;
                if super::calendar::is_leap(y) && n >= 60 {
                    d += 1;
                }
                d
            }
            DayRule::Julian0(n) => days_from_civil(y, 1, 1) + n as i64,
            DayRule::MonthWeekDay(m, w, wd) => {
                let first = days_from_civil(y, m as i64, 1);
                // iso_weekday is 1 = Monday .. 7 = Sunday; POSIX uses 0 = Sunday.
                let first_wd = (iso_weekday(first) % 7) as i64;
                let mut d = first + (wd as i64 - first_wd).rem_euclid(7) + (w as i64 - 1) * 7;
                let last = first + days_in_month(y, m) as i64 - 1;
                while d > last {
                    d -= 7;
                }
                d
            }
        }
    }
}

impl PosixRule {
    /**
     * Parse `std offset [dst [offset] [,start[/time],end[/time]]]`. Names are skipped:
     * only offsets matter for conversion. Offsets are written west-positive and are
     * negated here.
     */
    fn parse(text: &[u8]) -> Result<PosixRule, TzifError> {
        let mut p = PosixParser { s: text, i: 0 };
        p.name()?;
        let std_offset = p
            .offset()?
            .checked_neg()
            .ok_or(TzifError("malformed POSIX TZ rule"))?;
        if p.at_end() {
            return Ok(PosixRule {
                std_offset,
                dst: None,
            });
        }
        p.name()?;
        let dst_offset = if p
            .peek()
            .is_some_and(|c| c == b'+' || c == b'-' || c.is_ascii_digit())
        {
            p.offset()?
                .checked_neg()
                .ok_or(TzifError("malformed POSIX TZ rule"))?
        } else {
            std_offset
                .checked_add(3600)
                .ok_or(TzifError("malformed POSIX TZ rule"))?
        };
        let (start, end) = if p.at_end() {
            // POSIX leaves the default rule to the implementation; the US rule is the usual one.
            (
                (DayRule::MonthWeekDay(3, 2, 0), 7200),
                (DayRule::MonthWeekDay(11, 1, 0), 7200),
            )
        } else {
            p.expect(b',')?;
            let start = p.date_time()?;
            p.expect(b',')?;
            let end = p.date_time()?;
            (start, end)
        };
        if !p.at_end() {
            return Err(TzifError("trailing text after POSIX TZ rule"));
        }
        Ok(PosixRule {
            std_offset,
            dst: Some(DstRule {
                offset: dst_offset,
                start,
                end,
            }),
        })
    }

    /** The (UTC instant, new offset) changes of `year`, in time order. */
    fn transitions_in(&self, year: i32) -> Vec<(i64, i32)> {
        let Some(dst) = &self.dst else {
            return Vec::new();
        };
        let start = dst
            .start
            .0
            .day_in(year)
            .saturating_mul(SECONDS_PER_DAY)
            .saturating_add(i64::from(dst.start.1))
            .saturating_sub(i64::from(self.std_offset));
        let end = dst
            .end
            .0
            .day_in(year)
            .saturating_mul(SECONDS_PER_DAY)
            .saturating_add(i64::from(dst.end.1))
            .saturating_sub(i64::from(dst.offset));
        let mut out = vec![(start, dst.offset), (end, self.std_offset)];
        out.sort_by_key(|c| c.0);
        out
    }

    /** The offset at `utc`, evaluating the rule for its year (used past the generated range). */
    fn offset_at(&self, utc: i64) -> i32 {
        let year = year_of(utc.saturating_add(self.std_offset as i64));
        let mut offset = self.std_offset;
        // Include `year + 1` as well as `year - 1`: a transition near Jan 1 with a
        // positive offset or negative RFC 8536 transition time can fall in late Dec.
        let mut best = i64::MIN;
        for y in [year.saturating_sub(1), year, year.saturating_add(1)] {
            for (t, off) in self.transitions_in(y) {
                if t <= utc && t > best {
                    best = t;
                    offset = off;
                }
            }
        }
        offset
    }

    /** [`ZoneRules::local_to_utc`] for instants past the generated range. */
    fn local_to_utc(&self, local: i64) -> i64 {
        let year = year_of(local);
        let mut offset = self.std_offset;
        let mut best = i64::MIN;
        let previous_of = |t: i64| self.offset_at(t.saturating_sub(1));
        for y in [year.saturating_sub(1), year, year.saturating_add(1)] {
            for (t, off) in self.transitions_in(y) {
                let threshold = t.saturating_add(previous_of(t) as i64);
                if threshold <= local && threshold > best {
                    best = threshold;
                    offset = off;
                }
            }
        }
        local.saturating_sub(offset as i64)
    }
}

struct PosixParser<'a> {
    s: &'a [u8],
    i: usize,
}

impl PosixParser<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn at_end(&self) -> bool {
        self.i >= self.s.len()
    }

    fn expect(&mut self, c: u8) -> Result<(), TzifError> {
        if self.peek() == Some(c) {
            self.i += 1;
            Ok(())
        } else {
            Err(TzifError("malformed POSIX TZ rule"))
        }
    }

    /** A zone abbreviation: three or more letters, or `<...>` quoted. */
    fn name(&mut self) -> Result<(), TzifError> {
        if self.peek() == Some(b'<') {
            let close = self.s[self.i..]
                .iter()
                .position(|&c| c == b'>')
                .ok_or(TzifError("malformed POSIX TZ rule"))?;
            self.i += close + 1;
            return Ok(());
        }
        let start = self.i;
        while self.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
            self.i += 1;
        }
        if self.i - start < 3 {
            return Err(TzifError("malformed POSIX TZ rule"));
        }
        Ok(())
    }

    fn number(&mut self) -> Result<i32, TzifError> {
        let start = self.i;
        let mut v: i32 = 0;
        while let Some(c) = self.peek().filter(u8::is_ascii_digit) {
            v = v
                .checked_mul(10)
                .and_then(|v| v.checked_add((c - b'0') as i32))
                .ok_or(TzifError("malformed POSIX TZ rule"))?;
            self.i += 1;
        }
        if self.i == start {
            return Err(TzifError("malformed POSIX TZ rule"));
        }
        Ok(v)
    }

    /** `[+|-]hh[:mm[:ss]]` in seconds, sign as written. */
    fn offset(&mut self) -> Result<i32, TzifError> {
        let sign = match self.peek() {
            Some(b'-') => {
                self.i += 1;
                -1
            }
            Some(b'+') => {
                self.i += 1;
                1
            }
            _ => 1,
        };
        let mut seconds = self
            .number()?
            .checked_mul(3600)
            .ok_or(TzifError("malformed POSIX TZ rule"))?;
        for scale in [60, 1] {
            if self.peek() != Some(b':') {
                break;
            }
            self.i += 1;
            let part = self
                .number()?
                .checked_mul(scale)
                .ok_or(TzifError("malformed POSIX TZ rule"))?;
            seconds = seconds
                .checked_add(part)
                .ok_or(TzifError("malformed POSIX TZ rule"))?;
        }
        seconds
            .checked_mul(sign)
            .ok_or(TzifError("malformed POSIX TZ rule"))
    }

    fn date_time(&mut self) -> Result<(DayRule, i32), TzifError> {
        let day = match self.peek() {
            Some(b'J') => {
                self.i += 1;
                let n = self.number()?;
                if !(1..=365).contains(&n) {
                    return Err(TzifError("malformed POSIX TZ rule"));
                }
                DayRule::Julian1(n as u16)
            }
            Some(b'M') => {
                self.i += 1;
                let m = self.number()?;
                self.expect(b'.')?;
                let w = self.number()?;
                self.expect(b'.')?;
                let d = self.number()?;
                if !(1..=12).contains(&m) || !(1..=5).contains(&w) || !(0..=6).contains(&d) {
                    return Err(TzifError("malformed POSIX TZ rule"));
                }
                DayRule::MonthWeekDay(m as u8, w as u8, d as u8)
            }
            _ => {
                let n = self.number()?;
                if !(0..=365).contains(&n) {
                    return Err(TzifError("malformed POSIX TZ rule"));
                }
                DayRule::Julian0(n as u16)
            }
        };
        let time = if self.peek() == Some(b'/') {
            self.i += 1;
            self.offset()?
        } else {
            7200
        };
        Ok((day, time))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = SECONDS_PER_DAY;

    fn utc(y: i64, m: i64, d: i64, h: i64, mi: i64) -> i64 {
        days_from_civil(y, m, d) * DAY + h * 3600 + mi * 60
    }

    #[test]
    fn posix_rules_generate_european_and_southern_transitions() {
        let berlin = ZoneRules::from_posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
        assert_eq!(berlin.offset_at(utc(2024, 3, 31, 0, 59)), 3600);
        assert_eq!(berlin.offset_at(utc(2024, 3, 31, 1, 0)), 7200);
        assert_eq!(berlin.offset_at(utc(2024, 10, 27, 0, 59)), 7200);
        assert_eq!(berlin.offset_at(utc(2024, 10, 27, 1, 0)), 3600);
        // Past the generated range the rule is evaluated directly.
        assert_eq!(berlin.offset_at(utc(2400, 7, 1, 0, 0)), 7200);
        assert_eq!(berlin.offset_at(utc(2400, 1, 1, 0, 0)), 3600);

        // Santiago: DST from the first Sunday of September to the first Sunday of April,
        // changing at 24:00 local time.
        let santiago = ZoneRules::from_posix("<-04>4<-03>,M9.1.6/24,M4.1.6/24").unwrap();
        assert_eq!(santiago.offset_at(utc(2024, 7, 1, 0, 0)), -4 * 3600);
        assert_eq!(santiago.offset_at(utc(2024, 12, 1, 0, 0)), -3 * 3600);
        assert_eq!(
            santiago.local_to_utc(utc(2024, 9, 8, 0, 30)),
            utc(2024, 9, 8, 3, 30)
        );
        assert_eq!(
            santiago.local_to_utc(utc(2024, 4, 7, 0, 30)),
            utc(2024, 4, 7, 4, 30)
        );
    }

    #[test]
    fn local_times_in_gaps_and_overlaps_resolve_like_reference() {
        let berlin = ZoneRules::from_posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
        assert_eq!(
            berlin.local_to_utc(utc(2024, 3, 31, 1, 59) + 59),
            1_711_846_799
        );
        assert_eq!(berlin.local_to_utc(utc(2024, 3, 31, 2, 30)), 1_711_845_000);
        assert_eq!(berlin.local_to_utc(utc(2024, 3, 31, 3, 0)), 1_711_846_800);
        assert_eq!(
            berlin.local_to_utc(utc(2024, 10, 27, 1, 59) + 59),
            1_729_987_199
        );
        assert_eq!(berlin.local_to_utc(utc(2024, 10, 27, 2, 30)), 1_729_989_000);
        assert_eq!(berlin.local_to_utc(utc(2024, 10, 27, 3, 0)), 1_729_994_400);
    }

    #[test]
    fn rejects_malformed_input() {
        assert!(parse_tzif(b"").is_err());
        assert!(parse_tzif(b"TZif2").is_err());
        assert!(parse_tzif(b"NOPE0000000000000000000000000000000000000000").is_err());
        for bad in [
            "",
            "AB1",
            "CET",
            "CET-1CEST,M13.1.0,M10.5.0",
            "CET-1CEST,M3.5.0",
            "CET-1x",
            "FOO9999999",
        ] {
            assert!(ZoneRules::from_posix(bad).is_err(), "{bad:?}");
        }
        // Extreme header counts must return truncated error without arithmetic overflow.
        let mut bad_header = b"TZif\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0".to_vec();
        for count in [0u32, 0, 0, u32::MAX, 1, 0] {
            bad_header.extend_from_slice(&count.to_be_bytes());
        }
        assert!(parse_tzif(&bad_header).is_err());
        // Early-Jan transitions with positive offset or negative RFC 8536 time past year 2300.
        let early_jan = ZoneRules::from_posix("STD0DST-1,M1.1.0/-12,M7.1.0/0").unwrap();
        assert_eq!(early_jan.offset_at(utc(2400, 1, 1, 12, 0)), 3600);
        let plus_year_boundary = ZoneRules::from_posix("STD-11DST-12,M1.1.1/0,M7.1.1/0").unwrap();
        // 2401-01-01 is Monday: M1.1.1/0 in STD (+11h) is 2400-12-31 13:00 UTC.
        assert_eq!(
            plus_year_boundary.offset_at(utc(2400, 12, 31, 13, 0)),
            12 * 3600
        );
        assert_eq!(
            ZoneRules::from_posix("<+0545>-5:45").unwrap().offset_at(0),
            5 * 3600 + 45 * 60
        );
        assert_eq!(
            ZoneRules::from_posix("EST5EDT")
                .unwrap()
                .offset_at(utc(2024, 7, 1, 0, 0)),
            -4 * 3600
        );
    }

    #[test]
    fn year_boundary_and_southern_hemisphere_initial_offset_are_accurate() {
        // 2301-01-01 is Tuesday (weekday 2): M1.1.2/0 in STD (+11h) is 2300-12-31 13:00 UTC,
        // which falls inside `GENERATE_THROUGH_YEAR` (2300).
        let plus_year_boundary = ZoneRules::from_posix("STD-11DST-12,M1.1.2/0,M7.1.2/0").unwrap();
        assert_eq!(
            plus_year_boundary.offset_at(utc(2300, 12, 31, 12, 59)),
            11 * 3600
        );
        assert_eq!(
            plus_year_boundary.offset_at(utc(2300, 12, 31, 13, 0)),
            12 * 3600
        );

        // Negative RFC 8536 transition time on 2301-01-01 places BOTH the UTC
        // transition and local threshold on 2300-12-31 12:00.
        let neg_time = ZoneRules::from_posix("STD0DST-1,M1.1.2/-12,M7.1.2/0").unwrap();
        assert_eq!(neg_time.offset_at(utc(2300, 12, 31, 11, 59)), 0);
        assert_eq!(neg_time.offset_at(utc(2300, 12, 31, 12, 0)), 3600);
        assert_eq!(
            neg_time.local_to_utc(utc(2300, 12, 31, 13, 0)),
            utc(2300, 12, 31, 12, 0)
        );

        // Southern-hemisphere POSIX rules start the year in DST, not standard time.
        let santiago = ZoneRules::from_posix("<-04>4<-03>,M9.1.6/24,M4.1.6/24").unwrap();
        assert_eq!(santiago.offset_at(utc(1900, 1, 15, 0, 0)), -3 * 3600);
        assert_eq!(santiago.offset_at(utc(1900, 7, 15, 0, 0)), -4 * 3600);
    }
}
