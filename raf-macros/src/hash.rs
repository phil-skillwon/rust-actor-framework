//! Compile-time deterministic hashing identical to `raf::protocol`.
//!
//! Bit-exact parity with `src/protocol.rs` is verified by integration tests.

const FNV_OFFSET_BASIS_64: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME_64: u64 = 0x0000_0100_0000_01b3;

#[inline]
pub(crate) const fn const_mix64(a: u64, b: u64) -> u64 {
    let mut x = a ^ b.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
pub(crate) const fn stable_hash64(bytes: &[u8]) -> u64 {
    let mut h = FNV_OFFSET_BASIS_64;
    let mut i = 0;
    while i < bytes.len() {
        h ^= bytes[i] as u64;
        h = h.wrapping_mul(FNV_PRIME_64);
        i += 1;
    }
    const_mix64(h, bytes.len() as u64)
}

#[inline]
pub(crate) const fn stable_protocol_id(wire_name: &str) -> u64 {
    stable_hash64(wire_name.as_bytes())
}

#[inline]
pub(crate) const fn stable_variant_id(protocol_name: &str, variant_name: &str) -> u32 {
    let mut h = FNV_OFFSET_BASIS_64;
    let p = protocol_name.as_bytes();
    let v = variant_name.as_bytes();
    let mut i = 0;
    while i < p.len() {
        h ^= p[i] as u64;
        h = h.wrapping_mul(FNV_PRIME_64);
        i += 1;
    }
    h ^= b':' as u64;
    h = h.wrapping_mul(FNV_PRIME_64);
    h ^= b':' as u64;
    h = h.wrapping_mul(FNV_PRIME_64);
    let mut j = 0;
    while j < v.len() {
        h ^= v[j] as u64;
        h = h.wrapping_mul(FNV_PRIME_64);
        j += 1;
    }
    let mixed = const_mix64(h, (p.len() + 2 + v.len()) as u64);
    (mixed ^ (mixed >> 32)) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_functions_are_deterministic() {
        assert_eq!(
            stable_protocol_id("demo.calculator"),
            stable_protocol_id("demo.calculator")
        );
        assert_ne!(
            stable_protocol_id("demo.calculator"),
            stable_protocol_id("demo.other")
        );
        assert_eq!(
            stable_variant_id("demo.calculator", "Add"),
            stable_variant_id("demo.calculator", "Add")
        );
        assert_ne!(
            stable_variant_id("demo.calculator", "Add"),
            stable_variant_id("demo.calculator", "Sub")
        );
    }
}
