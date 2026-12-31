/*! Apache DataSketches theta sketches, including the engine's compact-state framing. */

use coordinator_types::Result;

use super::state::{read_array, read_string, write_var_uint};

const SEED: u64 = 9001;
const MAX_THETA: u64 = i64::MAX as u64;
const NOMINAL: usize = 4096;

pub(super) fn hash64(bytes: &[u8]) -> u64 {
    murmur128(bytes, SEED).0 >> 1
}

fn murmur128(bytes: &[u8], seed: u64) -> (u64, u64) {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let mut h1 = seed;
    let mut h2 = seed;
    let (chunks, tail) = bytes.as_chunks::<16>();
    for chunk in chunks {
        let mut k1 = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        let mut k2 = u64::from_le_bytes([
            chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14], chunk[15],
        ]);
        k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(0x52dce729);
        k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
        h2 ^= k2;
        h2 = h2
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(0x38495ab5);
    }
    let mut k1 = 0u64;
    let mut k2 = 0u64;
    for (at, byte) in tail.iter().enumerate() {
        if at < 8 {
            k1 ^= u64::from(*byte) << (at * 8);
        } else {
            k2 ^= u64::from(*byte) << ((at - 8) * 8);
        }
    }
    if tail.len() > 8 {
        k2 = k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
        h2 ^= k2;
    }
    if !tail.is_empty() {
        k1 = k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
        h1 ^= k1;
    }
    h1 ^= bytes.len() as u64;
    h2 ^= bytes.len() as u64;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = mix(h1);
    h2 = mix(h2);
    (h1.wrapping_add(h2), h2.wrapping_add(h1))
}

fn mix(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ (value >> 33)
}

fn seed_hash() -> u16 {
    murmur128(&SEED.to_le_bytes(), 0).0 as u16
}

pub(super) struct Theta {
    entries: Vec<u64>,
    lg_size: u8,
    count: usize,
    theta: u64,
    union_theta: u64,
    empty: bool,
    merged: bool,
}

impl Default for Theta {
    fn default() -> Self {
        Self {
            entries: vec![0; 32],
            lg_size: 5,
            count: 0,
            theta: MAX_THETA,
            union_theta: MAX_THETA,
            empty: true,
            merged: false,
        }
    }
}

impl Theta {
    pub(super) fn heap_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<u64>()
    }

    pub(super) fn insert(&mut self, key: u64) {
        self.empty = false;
        if key == 0 || key >= self.theta {
            return;
        }
        self.insert_retained(key);
    }

    fn find(&self, entries: &[u64], key: u64) -> usize {
        let mask = entries.len() - 1;
        let stride = (2 * ((key >> self.lg_size) & 127) as usize) + 1;
        let mut at = key as usize & mask;
        while entries[at] != 0 && entries[at] != key {
            at = (at + stride) & mask;
        }
        at
    }

    fn insert_retained(&mut self, key: u64) {
        let at = self.find(&self.entries, key);
        if self.entries[at] != 0 {
            return;
        }
        self.entries[at] = key;
        self.count += 1;
        let threshold = if self.lg_size <= 12 {
            self.entries.len() / 2
        } else {
            self.entries.len() * 15 / 16
        };
        if self.count > threshold {
            if self.lg_size <= 12 {
                self.resize();
            } else {
                self.rebuild();
            }
        }
    }

    fn resize(&mut self) {
        self.lg_size = (self.lg_size + 3).min(13);
        let mut entries = vec![0; 1 << self.lg_size];
        for key in self.entries.iter().copied().filter(|key| *key != 0) {
            let at = self.find(&entries, key);
            entries[at] = key;
        }
        self.entries = entries;
    }

    fn rebuild(&mut self) {
        let mut values: Vec<u64> = self
            .entries
            .iter()
            .copied()
            .filter(|key| *key != 0)
            .collect();
        values.select_nth_unstable(NOMINAL);
        self.theta = values[NOMINAL];
        values.truncate(NOMINAL);
        self.entries.fill(0);
        self.count = 0;
        for key in values {
            self.insert_retained(key);
        }
    }

    fn merge(&mut self, other: &Theta) {
        if other.empty {
            return;
        }
        self.empty = false;
        self.merged = true;
        self.union_theta = self.union_theta.min(other.result_theta());
        for key in other.entries.iter().copied().filter(|key| *key != 0) {
            if key < self.union_theta && key < self.theta {
                self.insert_retained(key);
            }
        }
        self.union_theta = self.union_theta.min(self.theta);
    }

    fn result_theta(&self) -> u64 {
        self.theta.min(self.union_theta)
    }

    fn result(&self) -> (u64, Vec<u64>) {
        let mut theta = self.result_theta();
        let mut entries: Vec<u64> = self
            .entries
            .iter()
            .copied()
            .filter(|key| *key != 0 && *key < theta)
            .collect();
        if self.merged {
            if entries.len() > NOMINAL {
                entries.select_nth_unstable(NOMINAL);
                theta = entries[NOMINAL];
                entries.truncate(NOMINAL);
            }
            entries.sort_unstable();
        }
        (theta, entries)
    }

    pub(super) fn size(&self) -> u64 {
        if self.empty {
            return 0;
        }
        let (theta, entries) = self.result();
        (entries.len() as f64 / (theta as f64 / MAX_THETA as f64)) as u64
    }

    pub(super) fn write(&self, out: &mut Vec<u8>) {
        if self.empty {
            write_var_uint(0, out);
            return;
        }
        let (theta, entries) = self.result();
        let mut bytes = Vec::with_capacity(24 + entries.len() * 8);
        let estimation = theta < MAX_THETA;
        let longs = if estimation {
            3
        } else if entries.len() == 1 {
            1
        } else {
            2
        };
        bytes.extend_from_slice(&[longs, 3, 3, 0, 0, 0x1a]);
        bytes.extend_from_slice(&seed_hash().to_le_bytes());
        if longs > 1 {
            bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&0u32.to_le_bytes());
        }
        if estimation {
            bytes.extend_from_slice(&theta.to_le_bytes());
        }
        for key in entries {
            bytes.extend_from_slice(&key.to_le_bytes());
        }
        write_var_uint(bytes.len() as u64, out);
        out.extend_from_slice(&bytes);
    }

    pub(super) fn read(&mut self, input: &mut &[u8]) -> Result<()> {
        let bytes = read_string(input)?;
        if bytes.is_empty() {
            return Ok(());
        }
        if bytes.len() < 8 {
            return Err(super::state::corrupt("short compact theta sketch"));
        }
        let longs = bytes[0];
        let version = bytes[1];
        let kind = bytes[2];
        let flags = bytes[5];
        let seed = u16::from_le_bytes([bytes[6], bytes[7]]);
        if version != 3 || kind != 3 || !(1..=3).contains(&longs) {
            return Err(super::state::corrupt(
                "unsupported compact theta sketch header",
            ));
        }
        let empty = flags & 4 != 0;
        if !empty && seed != seed_hash() {
            return Err(super::state::corrupt("incompatible theta sketch seed"));
        }
        let mut rest = &bytes[8..];
        let mut count = if !empty && longs == 1 { 1 } else { 0 };
        let mut theta = MAX_THETA;
        if !empty && longs > 1 {
            count = u32::from_le_bytes(read_array(&mut rest)?) as usize;
            let _: [u8; 4] = read_array(&mut rest)?;
            if count > 67_108_864 {
                return Err(super::state::corrupt("too many theta sketch entries"));
            }
        }
        if longs == 3 {
            theta = u64::from_le_bytes(read_array(&mut rest)?);
            if theta == 0 || theta > MAX_THETA {
                return Err(super::state::corrupt("invalid theta sketch threshold"));
            }
        }
        if rest.len() != count * 8 {
            return Err(super::state::corrupt("wrong compact theta sketch length"));
        }
        let mut other = Theta {
            empty,
            merged: true,
            union_theta: theta,
            ..Theta::default()
        };
        for _ in 0..count {
            let key = u64::from_le_bytes(read_array(&mut rest)?);
            if key == 0 || key >= theta {
                return Err(super::state::corrupt("invalid retained theta sketch hash"));
            }
            other.insert_retained(key);
        }
        self.merge(&other);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_and_one_value_state_match_datasketches() {
        assert_eq!(hash64(&1u8.to_le_bytes()), 0x03e8_401e_3300_9f64);
        assert_eq!(hash64(b"x"), 0x68f63e82d9497139);
        let mut theta = Theta::default();
        theta.insert(hash64(b"x"));
        let mut state = Vec::new();
        theta.write(&mut state);
        assert_eq!(state.len(), 17);
        assert_eq!(state[0], 16);
        assert_eq!(&state[1..9], &[1, 3, 3, 0, 0, 0x1a, 0xcc, 0x93]);
        let mut merged = Theta::default();
        merged.read(&mut &state[..]).unwrap();
        assert_eq!(merged.size(), 1);

        // A compact theta sketch with theta == 0 must be rejected as corrupt.
        let mut bad = Vec::new();
        let mut body = vec![3, 3, 3, 0, 0, 0x1a];
        body.extend_from_slice(&seed_hash().to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&0u64.to_le_bytes());
        write_var_uint(body.len() as u64, &mut bad);
        bad.extend_from_slice(&body);
        assert_eq!(
            merged.read(&mut &bad[..]).unwrap_err().error_code(),
            coordinator_types::ErrorCode::FormatError
        );
    }
}
