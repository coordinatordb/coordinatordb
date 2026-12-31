/*! Pinned CityHash 1.0.2, including its 128-to-64-bit combiner. */

use std::num::Wrapping as W;

const K0: W<u64> = W(0xc3a5c85c97cb3127);
const K1: W<u64> = W(0xb492b66fbe98f273);
const K2: W<u64> = W(0x9ae16a3b2f90404f);
const K3: W<u64> = W(0xc949d7c7509e6557);
const KMUL: W<u64> = W(0x9ddfea08eb382d69);

fn fetch64(input: &[u8]) -> W<u64> {
    W(u64::from_le_bytes([
        input[0], input[1], input[2], input[3], input[4], input[5], input[6], input[7],
    ]))
}

fn fetch32(input: &[u8]) -> W<u64> {
    W(u32::from_le_bytes([input[0], input[1], input[2], input[3]]) as u64)
}

fn rotate(value: W<u64>, shift: u32) -> W<u64> {
    if shift == 0 {
        value
    } else {
        W(value.0.rotate_right(shift))
    }
}

fn shift_mix(value: W<u64>) -> W<u64> {
    value ^ (value >> 47)
}

pub(crate) fn hash128to64(u: W<u64>, v: W<u64>) -> W<u64> {
    let mut a = (u ^ v) * KMUL;
    a ^= a >> 47;
    let mut b = (v ^ a) * KMUL;
    b ^= b >> 47;
    b *= KMUL;
    b
}

fn hash_len16(u: W<u64>, v: W<u64>) -> W<u64> {
    hash128to64(u, v)
}

fn hash_len0to16(input: &[u8]) -> W<u64> {
    let len = input.len();
    if len > 8 {
        let a = fetch64(input);
        let b = fetch64(&input[len - 8..]);
        return hash_len16(a, rotate(b + W(len as u64), len as u32)) ^ b;
    }
    if len >= 4 {
        let a = fetch32(input);
        return hash_len16(W(len as u64) + (a << 3), fetch32(&input[len - 4..]));
    }
    if len > 0 {
        let a = input[0] as u64;
        let b = input[len >> 1] as u64;
        let c = input[len - 1] as u64;
        let y = a + (b << 8);
        let z = len as u64 + (c << 2);
        return shift_mix((W(y) * K2) ^ (W(z) * K3)) * K2;
    }
    K2
}

fn hash_len17to32(input: &[u8]) -> W<u64> {
    let len = input.len();
    let a = fetch64(input) * K1;
    let b = fetch64(&input[8..]);
    let c = fetch64(&input[len - 8..]) * K2;
    let d = fetch64(&input[len - 16..]) * K0;
    hash_len16(
        rotate(a - b, 43) + rotate(c, 30) + d,
        a + rotate(b ^ K3, 20) - c + W(len as u64),
    )
}

fn weak_hash32_with_seeds(
    w: W<u64>,
    x: W<u64>,
    y: W<u64>,
    z: W<u64>,
    a: W<u64>,
    b: W<u64>,
) -> (W<u64>, W<u64>) {
    let mut a = a + w;
    let mut b = rotate(b + a + z, 21);
    let c = a;
    a += x;
    a += y;
    b += rotate(a, 44);
    (a + z, b + c)
}

fn weak_hash32(input: &[u8], a: W<u64>, b: W<u64>) -> (W<u64>, W<u64>) {
    weak_hash32_with_seeds(
        fetch64(input),
        fetch64(&input[8..]),
        fetch64(&input[16..]),
        fetch64(&input[24..]),
        a,
        b,
    )
}

fn hash_len33to64(input: &[u8]) -> W<u64> {
    let len = input.len();
    let z = fetch64(&input[24..]);
    let mut a = fetch64(input) + (W(len as u64) + fetch64(&input[len - 16..])) * K0;
    let mut b = rotate(a + z, 52);
    let mut c = rotate(a, 37);
    a += fetch64(&input[8..]);
    c += rotate(a, 7);
    a += fetch64(&input[16..]);
    let vf = a + z;
    let vs = b + rotate(a, 31) + c;
    a = fetch64(&input[16..]) + fetch64(&input[len - 32..]);
    let z = fetch64(&input[len - 8..]);
    b = rotate(a + z, 52);
    c = rotate(a, 37);
    a += fetch64(&input[len - 24..]);
    c += rotate(a, 7);
    a += fetch64(&input[len - 16..]);
    let wf = a + z;
    let ws = b + rotate(a, 31) + c;
    let r = shift_mix((vf + ws) * K2 + (wf + vs) * K0);
    shift_mix(r * K0 + vs) * K2
}

pub(crate) fn city_hash64(input: &[u8]) -> u64 {
    let len = input.len();
    if len <= 32 {
        if len <= 16 {
            return hash_len0to16(input).0;
        }
        return hash_len17to32(input).0;
    }
    if len <= 64 {
        return hash_len33to64(input).0;
    }

    let mut s = input;
    let mut x = fetch64(s);
    let mut y = fetch64(&s[len - 16..]) ^ K1;
    let mut z = fetch64(&s[len - 56..]) ^ K0;
    let mut v = weak_hash32(&s[len - 64..], W(len as u64), y);
    let mut w = weak_hash32(&s[len - 32..], W(len as u64) * K1, K0);
    z += shift_mix(v.1) * K1;
    x = rotate(z + x, 39) * K1;
    y = rotate(y, 33) * K1;

    let mut remaining = (len - 1) & !63;
    loop {
        x = rotate(x + y + v.0 + fetch64(&s[16..]), 37) * K1;
        y = rotate(y + v.1 + fetch64(&s[48..]), 42) * K1;
        x ^= w.1;
        y ^= v.0;
        z = rotate(z ^ w.0, 33);
        v = weak_hash32(s, v.1 * K1, x + w.0);
        w = weak_hash32(&s[32..], z + w.1, y);
        std::mem::swap(&mut z, &mut x);
        s = &s[64..];
        remaining -= 64;
        if remaining == 0 {
            break;
        }
    }
    hash_len16(
        hash_len16(v.0, w.0) + shift_mix(y) * K1 + z,
        hash_len16(v.1, w.1) + x,
    )
    .0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn city_hash_matches_reference_values() {
        assert_eq!(city_hash64(b""), 0x9ae16a3b2f90404f);
        assert_eq!(city_hash64(b"Moscow"), 12507901496292878638);
        assert_eq!(city_hash64(b"x"), 5748889492429595544);
        assert_eq!(
            city_hash64(b"abcdefghijklmnopqrstuvwxyz"),
            15358950491435023419
        );
        assert_eq!(
            city_hash64(b"abcdefghijklmnopqrstuvwxyz0123456789"),
            7935469073962021281
        );
        assert_eq!(
            city_hash64(b"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
            16971228044470368258
        );
        assert_eq!(
            city_hash64(
                b"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
            ),
            11070015161338259996
        );
    }
}
