/*!
 * ICU's binary data containers: the `DataHeader` every ICU data item starts with, and
 * the common data file (`icudt78l.dat`) that packs the items of a release under their
 * names (`icudt78l/coll/de.res`).
 */

/**
 * The header of an ICU data item, as `udata.h` lays it out: the header size (`u16`),
 * the magic bytes `0xda 0x27`, then `UDataInfo`, whose format, format version, and data
 * version say what the payload is.
 */
#[derive(Debug, Clone, Copy)]
pub struct Item<'a> {
    /** `UDataInfo.dataFormat`: `UCol`, `Nrm2`, `ResB`, `pnam`, `CmnD`. */
    pub format: [u8; 4],
    /** `UDataInfo.formatVersion`: the layout of the payload. */
    pub format_version: [u8; 4],
    /** `UDataInfo.dataVersion`: the version of the data (the Unicode version of `Nrm2`). */
    pub data_version: [u8; 4],
    /** The bytes after the header. */
    pub payload: &'a [u8],
}

/**
 * Read the header of the data item `bytes`.
 *
 * # Errors
 *
 * Fails when `bytes` is shorter than its header, lacks the magic bytes, or is not
 * little-endian, ASCII-family data with 2-byte UChars (the layout of `icudt78l`).
 *
 * # Examples
 *
 * ```ignore
 * let nfc = dat::item(&std::fs::read("nfc.nrm")?)?;
 * assert_eq!(&nfc.format, b"Nrm2");
 * ```
 */
pub fn item(bytes: &[u8]) -> Result<Item<'_>, String> {
    if bytes.len() < 24 {
        return Err(format!(
            "a data item of {} bytes has no header",
            bytes.len()
        ));
    }
    let header_size = usize::from(u16::from_le_bytes([bytes[0], bytes[1]]));
    if bytes[2] != 0xda || bytes[3] != 0x27 {
        return Err("a data item lacks the magic bytes 0xda 0x27".into());
    }
    if header_size < 24 || header_size > bytes.len() {
        return Err(format!("a data item has a header of {header_size} bytes"));
    }
    // UDataInfo: size, reserved word, isBigEndian, charsetFamily, sizeofUChar, reserved.
    if bytes[8] != 0 || bytes[9] != 0 || bytes[10] != 2 {
        return Err("a data item is not little-endian ASCII data with 2-byte UChars".into());
    }
    let four = |at: usize| [bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]];
    Ok(Item {
        format: four(12),
        format_version: four(16),
        data_version: four(20),
        payload: &bytes[header_size..],
    })
}

/**
 * The items of a common data file, by name, each with its own header.
 *
 * The payload of the file (format `CmnD`) is a table of contents: the item count, then
 * per item the offset of its NUL-terminated name and the offset of its bytes, both
 * from the start of the payload. An item runs to the next item's offset.
 *
 * # Errors
 *
 * Fails when `bytes` is no common data file or its table of contents points outside it.
 */
pub fn common_data(bytes: &[u8]) -> Result<Vec<(&str, &[u8])>, String> {
    let file = item(bytes)?;
    if &file.format != b"CmnD" {
        return Err(format!(
            "the common data file has the format {:?}",
            file.format
        ));
    }
    let toc = file.payload;
    let u32_at = |at: usize| -> Result<usize, String> {
        toc.get(at..at + 4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
            .ok_or_else(|| "the table of contents runs past the file".to_string())
    };
    let count = u32_at(0)?;
    let mut entries = Vec::with_capacity(count);
    for i in 0..count {
        let name_at = u32_at(4 + 8 * i)?;
        let data_at = u32_at(8 + 8 * i)?;
        let name_bytes = toc
            .get(name_at..)
            .ok_or("an item name lies past the file")?;
        let end = name_bytes
            .iter()
            .position(|&b| b == 0)
            .ok_or("an item name is not terminated")?;
        let name =
            std::str::from_utf8(&name_bytes[..end]).map_err(|_| "an item name is not UTF-8")?;
        if data_at > toc.len() {
            return Err(format!("item {name} lies past the file"));
        }
        entries.push((name, data_at));
    }
    let mut starts: Vec<usize> = entries.iter().map(|&(_, at)| at).collect();
    starts.sort_unstable();
    Ok(entries
        .into_iter()
        .map(|(name, at)| {
            let next = starts.partition_point(|&s| s <= at);
            let end = starts.get(next).copied().unwrap_or(toc.len());
            (name, &toc[at..end])
        })
        .collect())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{common_data, item};

    /** A data item: a 32-byte header of `format` over `payload`. */
    pub(crate) fn make_item(format: &[u8; 4], format_version: u8, payload: &[u8]) -> Vec<u8> {
        let mut b = vec![0u8; 32];
        b[0..2].copy_from_slice(&32u16.to_le_bytes());
        b[2] = 0xda;
        b[3] = 0x27;
        b[4..6].copy_from_slice(&20u16.to_le_bytes());
        b[10] = 2;
        b[12..16].copy_from_slice(format);
        b[16] = format_version;
        b[20] = 17;
        b.extend_from_slice(payload);
        b
    }

    #[test]
    fn an_item_header_is_read() {
        let bytes = make_item(b"Nrm2", 5, &[1, 2, 3]);
        let it = item(&bytes).unwrap();
        assert_eq!(&it.format, b"Nrm2");
        assert_eq!(it.format_version, [5, 0, 0, 0]);
        assert_eq!(it.data_version, [17, 0, 0, 0]);
        assert_eq!(it.payload, &[1, 2, 3]);
        assert!(item(&bytes[..10]).is_err());
        let mut bad = bytes.clone();
        bad[2] = 0;
        assert!(item(&bad).is_err());
    }

    #[test]
    fn the_items_of_a_common_data_file_are_found_by_name() {
        // Two items, "a/x" with 3 bytes and "b" with 2, stored out of name order.
        let mut toc = Vec::new();
        toc.extend_from_slice(&2u32.to_le_bytes());
        let names_at = 4 + 16;
        let data_at = names_at + 6;
        toc.extend_from_slice(&(names_at as u32).to_le_bytes());
        toc.extend_from_slice(&(data_at as u32 + 2).to_le_bytes());
        toc.extend_from_slice(&(names_at as u32 + 4).to_le_bytes());
        toc.extend_from_slice(&(data_at as u32).to_le_bytes());
        toc.extend_from_slice(b"a/x\0b\0");
        toc.extend_from_slice(&[9, 9, 1, 2, 3]);
        let file = make_item(b"CmnD", 1, &toc);
        let items = common_data(&file).unwrap();
        assert_eq!(items, [("a/x", &[1u8, 2, 3][..]), ("b", &[9u8, 9][..])]);
    }
}
