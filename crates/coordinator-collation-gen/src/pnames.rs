/*!
 * The names of the Script property values, from ICU's `pnames.icu` (`propname.h`):
 * what `u_getPropertyValueEnum(UCHAR_SCRIPT, name)` finds, which `colReorder` (`kr`)
 * reads its 4-letter script codes with.
 *
 * The payload starts with 8 `int32` indexes: `[0]` the byte offset of `valueMaps`,
 * `[1]` of the name tries, `[2]` of `nameGroups`, `[3]` its end. `valueMaps[0]` is the
 * number of property ranges; each range is `start, limit`, then per property the
 * offset of its names and the index of its value map. A value map is a trie offset,
 * then either `n < 0x10` ranges of values (`start, limit`, then a name group offset per
 * value) or `n - 0x10` sorted values followed by their name group offsets. A name group
 * is a count byte, then that many NUL-terminated names (an empty one for "n/a").
 */

/** `UCHAR_SCRIPT`. */
const UCHAR_SCRIPT: i32 = 0x100a;

/**
 * Every name of every Script value, as ICU matches names: ASCII lowercase, without
 * `-`, `_`, and ASCII white space (`containsName`). Sorted by name, one entry per name.
 *
 * # Errors
 *
 * Fails when `payload` is not the layout above, has no Script property, or gives two
 * values the same name.
 *
 * # Examples
 *
 * ```ignore
 * let names = pnames::script_names(dat::item(&pnames_icu)?.payload)?;
 * assert!(names.contains(&("grek".to_string(), 14)));
 * ```
 */
pub fn script_names(payload: &[u8]) -> Result<Vec<(String, i32)>, String> {
    let int_at = |byte: usize| -> Result<i32, String> {
        payload
            .get(byte..byte + 4)
            .map(|b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            .ok_or_else(|| "pnames.icu is shorter than its indexes say".to_string())
    };
    let maps_at = int_at(0)? as usize;
    let groups_at = int_at(8)? as usize;
    let groups_end = int_at(12)? as usize;
    let map = |i: usize| int_at(maps_at + 4 * i);
    let groups = payload
        .get(groups_at..groups_end)
        .ok_or("pnames.icu name groups lie past the data")?;

    // findProperty: the value map index of UCHAR_SCRIPT.
    let mut i = 1;
    let mut value_map = None;
    for _ in 0..map(0)? {
        let (start, limit) = (map(i)?, map(i + 1)?);
        i += 2;
        if (start..limit).contains(&UCHAR_SCRIPT) {
            value_map = Some(map(i + 2 * (UCHAR_SCRIPT - start) as usize + 1)? as usize);
            break;
        }
        i += 2 * (limit - start) as usize;
    }
    let value_map = value_map
        .filter(|&v| v != 0)
        .ok_or("pnames.icu has no Script values")?;

    // The (value, name group offset) pairs of the value map.
    let mut values = Vec::new();
    let mut at = value_map + 1;
    let ranges = map(at)?;
    at += 1;
    if ranges < 0x10 {
        for _ in 0..ranges {
            let (start, limit) = (map(at)?, map(at + 1)?);
            at += 2;
            for v in start..limit {
                values.push((v, map(at + (v - start) as usize)?));
            }
            at += (limit - start) as usize;
        }
    } else {
        let count = (ranges - 0x10) as usize;
        for k in 0..count {
            values.push((map(at + k)?, map(at + count + k)?));
        }
    }

    let mut names: Vec<(String, i32)> = Vec::new();
    for (value, group) in values {
        let group = groups
            .get(group as usize..)
            .ok_or("a Script name group lies past the data")?;
        let count = usize::from(*group.first().ok_or("a Script name group is empty")?);
        let mut rest = &group[1..];
        for _ in 0..count {
            let end = rest
                .iter()
                .position(|&b| b == 0)
                .ok_or("a Script name is not terminated")?;
            let name: String = rest[..end]
                .iter()
                .filter(|&&b| !matches!(b, b'-' | b'_' | b' ' | 0x09..=0x0d))
                .map(|&b| char::from(b.to_ascii_lowercase()))
                .collect();
            rest = &rest[end + 1..];
            if !name.is_empty() {
                names.push((name, value));
            }
        }
    }
    names.sort();
    names.dedup();
    if let Some(w) = names.windows(2).find(|w| w[0].0 == w[1].0) {
        return Err(format!("the Script name {} names two values", w[0].0));
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::script_names;

    #[test]
    fn script_names_are_read_and_normalized() {
        // valueMaps: 1 property range [0x100a, 0x100b) → (names 0, value map 5);
        // value map at 5: trie 0, 1 range [3, 5) → name groups 0 and 12.
        let maps: [i32; 11] = [1, 0x100a, 0x100b, 0, 5, 0, 1, 3, 5, 0, 12];
        let groups = b"\x02Ab\0Old_Abc\0\x01Cd-e\0";
        let maps_at = 32;
        let groups_at = maps_at + 4 * maps.len();
        let mut payload = Vec::new();
        for x in [
            maps_at,
            groups_at,
            groups_at,
            groups_at + groups.len(),
            0,
            0,
            0,
            0,
        ] {
            payload.extend_from_slice(&(x as i32).to_le_bytes());
        }
        for x in &maps {
            payload.extend_from_slice(&x.to_le_bytes());
        }
        payload.extend_from_slice(groups);
        assert_eq!(
            script_names(&payload).unwrap(),
            [
                ("ab".to_string(), 3),
                ("cde".to_string(), 4),
                ("oldabc".to_string(), 3)
            ]
        );
    }
}
