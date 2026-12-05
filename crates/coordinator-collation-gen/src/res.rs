/*!
 * ICU's binary resource bundles (`.res`, format `ResB` 2 and 3), as `uresdata.cpp`
 * reads them: the tables, strings, and binaries of the collation bundles.
 *
 * A bundle is 32-bit units. The first unit is the root resource, the next ones the
 * indexes (`[0] & 0xff` is their count, `[1]` the end of the key strings in units,
 * `[5]` the attributes). A resource is a 32-bit value: a type in the top 4 bits and an
 * offset in the other 28, in 32-bit units from the bundle start, or for the 16-bit
 * types in 16-bit units from the end of the keys. The collation bundles use no pool
 * bundle, which [`Bundle::new`] checks, so every key and string is the bundle's own.
 */

/** `URES_STRING`: a length, then UTF-16. */
const STRING: u32 = 0;
/** `URES_BINARY`: a length, then bytes. */
const BINARY: u32 = 1;
/** `URES_TABLE`: a 16-bit count, 16-bit key offsets, then 32-bit resources. */
const TABLE: u32 = 2;
/** `URES_ALIAS`: a path to another resource; the collation bundles have none. */
const ALIAS: u32 = 3;
/** `URES_TABLE32`: a 32-bit count, 32-bit key offsets, then 32-bit resources. */
const TABLE32: u32 = 4;
/** `URES_TABLE16`: in the 16-bit units, a count, keys, then 16-bit string resources. */
const TABLE16: u32 = 5;
/** `URES_STRING_V2`: a string in the 16-bit units. */
const STRING_V2: u32 = 6;

/** `URES_ATT_IS_POOL_BUNDLE | URES_ATT_USES_POOL_BUNDLE`. */
const POOL_ATTRIBUTES: i32 = 2 | 4;

/** A resource bundle over its bytes (the payload after the data header). */
#[derive(Debug, Clone, Copy)]
pub struct Bundle<'a> {
    /** The bundle bytes. */
    bytes: &'a [u8],
    /** The root resource, a table. */
    root: u32,
    /** The byte offset of the 16-bit units: the end of the key strings. */
    units16: usize,
}

impl<'a> Bundle<'a> {
    /**
     * Read the bundle `bytes` (the payload of an item of format `ResB`).
     *
     * # Errors
     *
     * Fails when `bytes` is too short for its indexes, or when the bundle is or uses a
     * pool bundle, which the collation bundles never do.
     */
    pub fn new(bytes: &'a [u8]) -> Result<Bundle<'a>, String> {
        let unit = |i: usize| -> Result<u32, String> {
            bytes
                .get(4 * i..4 * i + 4)
                .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
                .ok_or_else(|| "a resource bundle is shorter than its indexes".to_string())
        };
        let root = unit(0)?;
        let count = (unit(1)? & 0xff) as usize;
        if count < 5 {
            return Err(format!("a resource bundle has {count} indexes"));
        }
        let keys_top = unit(2)? as usize;
        let attributes = if count > 5 { unit(6)? as i32 } else { 0 };
        if attributes & POOL_ATTRIBUTES != 0 {
            return Err("a resource bundle is or uses a pool bundle".into());
        }
        Ok(Bundle {
            bytes,
            root,
            units16: keys_top * 4,
        })
    }

    /** The root table of the bundle. */
    pub fn root(&self) -> u32 {
        self.root
    }

    /** The 32-bit unit `i`. */
    fn u32_at(&self, i: usize) -> Option<u32> {
        let b = self.bytes.get(4 * i..4 * i + 4)?;
        Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    /** The 16-bit unit `i` of the 16-bit area. */
    fn u16_at(&self, i: usize) -> Option<u16> {
        let at = self.units16 + 2 * i;
        let b = self.bytes.get(at..at + 2)?;
        Some(u16::from_le_bytes([b[0], b[1]]))
    }

    /** The 16-bit unit `i` from the start of the bundle (in a 32-bit table). */
    fn u16_from_start(&self, i: usize) -> Option<u16> {
        let b = self.bytes.get(2 * i..2 * i + 2)?;
        Some(u16::from_le_bytes([b[0], b[1]]))
    }

    /** The NUL-terminated key at the byte offset `at`. */
    fn key(&self, at: usize) -> Option<&'a str> {
        let tail = self.bytes.get(at..)?;
        let end = tail.iter().position(|&b| b == 0)?;
        std::str::from_utf8(&tail[..end]).ok()
    }

    /**
     * The items of the table `res`, in key order, or `None` when `res` is no table.
     * The values of a 16-bit table are strings, made into `URES_STRING_V2` resources
     * as `makeResourceFrom16` does without a pool bundle.
     */
    pub fn table(&self, res: u32) -> Option<Vec<(&'a str, u32)>> {
        let (kind, offset) = (res >> 28, (res & 0x0fff_ffff) as usize);
        let mut items = Vec::new();
        match kind {
            TABLE if offset == 0 => {}
            TABLE => {
                // 16-bit count and keys from the table start, then the resources on a
                // 32-bit boundary.
                let first16 = 2 * offset;
                let count = usize::from(self.u16_from_start(first16)?);
                let values16 = first16 + 1 + count + (!count & 1);
                for i in 0..count {
                    let key = self.key(usize::from(self.u16_from_start(first16 + 1 + i)?))?;
                    items.push((key, self.u32_at(values16 / 2 + i)?));
                }
            }
            TABLE32 if offset == 0 => {}
            TABLE32 => {
                let count = self.u32_at(offset)? as usize;
                for i in 0..count {
                    let key = self.u32_at(offset + 1 + i)? as i32;
                    if key < 0 {
                        return None;
                    }
                    items.push((
                        self.key(key as usize)?,
                        self.u32_at(offset + 1 + count + i)?,
                    ));
                }
            }
            TABLE16 => {
                let count = usize::from(self.u16_at(offset)?);
                for i in 0..count {
                    let key = self.key(usize::from(self.u16_at(offset + 1 + i)?))?;
                    let value = u32::from(self.u16_at(offset + 1 + count + i)?);
                    items.push((key, (STRING_V2 << 28) | value));
                }
            }
            _ => return None,
        }
        Some(items)
    }

    /** The value of the key `key` in the table `res`, or `None` when it has none. */
    pub fn get(&self, res: u32, key: &str) -> Option<u32> {
        self.table(res)?
            .into_iter()
            .find(|&(k, _)| k == key)
            .map(|(_, v)| v)
    }

    /** The string `res`, or `None` when it is no string (or not UTF-16). */
    pub fn string(&self, res: u32) -> Option<String> {
        let (kind, offset) = (res >> 28, (res & 0x0fff_ffff) as usize);
        let units: Vec<u16> = match kind {
            STRING if offset == 0 => Vec::new(),
            STRING => {
                let len = self.u32_at(offset)? as usize;
                (0..len)
                    .map(|i| self.u16_from_start(2 * offset + 2 + i))
                    .collect::<Option<_>>()?
            }
            STRING_V2 => {
                // The first unit: a lead (not a trail surrogate) starts a NUL-terminated
                // string; DC00..DFEE holds the length, DFEF..DFFE and DFFF announce one
                // or two more length units.
                let first = self.u16_at(offset)?;
                let (start, len) = match first {
                    0xdc00..=0xdfee => (offset + 1, usize::from(first & 0x3ff)),
                    0xdfef..=0xdffe => (
                        offset + 2,
                        (usize::from(first - 0xdfef) << 16) | usize::from(self.u16_at(offset + 1)?),
                    ),
                    0xdfff => (
                        offset + 3,
                        (usize::from(self.u16_at(offset + 1)?) << 16)
                            | usize::from(self.u16_at(offset + 2)?),
                    ),
                    _ => {
                        let mut len = 0;
                        while self.u16_at(offset + len)? != 0 {
                            len += 1;
                        }
                        (offset, len)
                    }
                };
                (0..len)
                    .map(|i| self.u16_at(start + i))
                    .collect::<Option<_>>()?
            }
            _ => return None,
        };
        String::from_utf16(&units).ok()
    }

    /** The bytes of the binary `res`, or `None` when it is no binary. */
    pub fn binary(&self, res: u32) -> Option<&'a [u8]> {
        let (kind, offset) = (res >> 28, (res & 0x0fff_ffff) as usize);
        match kind {
            BINARY if offset == 0 => Some(&[]),
            BINARY => {
                let len = self.u32_at(offset)? as usize;
                self.bytes.get(4 * offset + 4..4 * offset + 4 + len)
            }
            _ => None,
        }
    }

    /** Whether `res` is an alias, a resource the collation bundles must not have. */
    pub fn is_alias(res: u32) -> bool {
        res >> 28 == ALIAS
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::Bundle;

    /**
     * A bundle with the root table `{ b: bin[1,2,3], k: "hé" (STRING), s: "ok" (STRING_V2,
     * NUL-terminated), t: table16 { x: "yz" (STRING_V2, explicit length) } }`.
     */
    pub(crate) fn sample() -> Vec<u8> {
        // Units: 0 root, 1..8 indexes (7), 8.. keys "b\0k\0s\0t\0x\0" padded to 12 bytes
        // (units 8..11), then the 16-bit area from unit 11.
        let mut u = vec![0u32; 8];
        u[1] = 7;
        let keys = b"b\0k\0s\0t\0x\0\0\0";
        let keys_top = 8 + keys.len() / 4;
        u[2] = keys_top as u32;
        let mut bytes: Vec<u8> = Vec::new();
        let mut units16: Vec<u16> = Vec::new();
        // 16-bit area: [0] "ok\0", [3] table16 {x: [6]}, [6] len 2 "yz".
        units16.extend_from_slice(&[b'o' as u16, b'k' as u16, 0]);
        units16.extend_from_slice(&[1, 40, 6]);
        units16.extend_from_slice(&[0xdc02, b'y' as u16, b'z' as u16, 0]);
        let after16 = keys_top + units16.len() / 2;
        // 32-bit area after the 16-bit one: binary, STRING, then the root table.
        let bin_at = after16;
        let str_at = bin_at + 2;
        let table_at = str_at + 2;
        u[0] = (2 << 28) | table_at as u32;
        for x in &u {
            bytes.extend_from_slice(&x.to_le_bytes());
        }
        bytes.extend_from_slice(keys);
        for x in &units16 {
            bytes.extend_from_slice(&x.to_le_bytes());
        }
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&[1, 2, 3, 0]);
        bytes.extend_from_slice(&2u32.to_le_bytes());
        for x in "hé".encode_utf16() {
            bytes.extend_from_slice(&x.to_le_bytes());
        }
        // TABLE: count 4, keys 32, 34, 36, 38 (bytes), padding to a 32-bit boundary.
        for x in [4u16, 32, 34, 36, 38, 0] {
            bytes.extend_from_slice(&x.to_le_bytes());
        }
        for x in [
            (1u32 << 28) | bin_at as u32,
            str_at as u32,
            6 << 28,
            (5 << 28) | 3,
        ] {
            bytes.extend_from_slice(&x.to_le_bytes());
        }
        bytes
    }

    #[test]
    fn tables_strings_and_binaries_are_read() {
        let bytes = sample();
        let b = Bundle::new(&bytes).unwrap();
        let root = b.table(b.root()).unwrap();
        assert_eq!(
            root.iter().map(|&(k, _)| k).collect::<Vec<_>>(),
            ["b", "k", "s", "t"]
        );
        assert_eq!(
            b.binary(b.get(b.root(), "b").unwrap()),
            Some(&[1u8, 2, 3][..])
        );
        assert_eq!(
            b.string(b.get(b.root(), "k").unwrap()).as_deref(),
            Some("hé")
        );
        assert_eq!(
            b.string(b.get(b.root(), "s").unwrap()).as_deref(),
            Some("ok")
        );
        let t = b.get(b.root(), "t").unwrap();
        assert_eq!(b.string(b.get(t, "x").unwrap()).as_deref(), Some("yz"));
        assert_eq!(b.get(b.root(), "z"), None);
        assert_eq!(b.binary(b.get(b.root(), "k").unwrap()), None);
    }

    #[test]
    fn a_pool_bundle_is_refused() {
        let mut bytes = sample();
        bytes[24..28].copy_from_slice(&4u32.to_le_bytes());
        assert!(Bundle::new(&bytes).is_err());
    }
}
