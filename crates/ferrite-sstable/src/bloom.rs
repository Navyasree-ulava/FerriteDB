//! Bloom filter over a table's user keys, so that a lookup for an absent key
//! usually reads no data block.
//!
//! Encoding: the bit array, then one byte holding the number of probes. Probe
//! positions come from one 64-bit hash by double hashing. The hash is part of
//! the on-disk format.

use ferrite_core::{Error, Result};

const MAX_PROBES: u8 = 30;

/// FNV-1a followed by a finalizer, which spreads FNV's weak low bits.
pub(crate) fn hash(key: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in key {
        h = (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// The bit positions a hash probes in an array of `bits` bits.
fn positions(hash: u64, probes: u8, bits: u64) -> impl Iterator<Item = u64> {
    let step = hash.rotate_right(32) | 1;
    (0..u64::from(probes)).map(move |i| hash.wrapping_add(i.wrapping_mul(step)) % bits)
}

/// Builds the filter for the given key hashes.
pub(crate) fn build(hashes: &[u64], bits_per_key: u32) -> Vec<u8> {
    // ln 2 probes per bit-per-key minimizes the false-positive rate.
    let probes = (f64::from(bits_per_key) * std::f64::consts::LN_2).round() as u8;
    let probes = probes.clamp(1, MAX_PROBES);
    let bytes = (hashes.len() * bits_per_key as usize).max(64).div_ceil(8);
    let mut out = vec![0u8; bytes];
    for &h in hashes {
        for bit in positions(h, probes, bytes as u64 * 8) {
            out[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }
    out.push(probes);
    out
}

/// A loaded filter.
#[derive(Debug)]
pub(crate) struct Filter {
    data: Vec<u8>,
}

impl Filter {
    pub(crate) fn new(data: Vec<u8>) -> Result<Filter> {
        match data.last() {
            Some(&probes) if data.len() > 1 && (1..=MAX_PROBES).contains(&probes) => {
                Ok(Filter { data })
            }
            _ => Err(Error::corruption("malformed bloom filter")),
        }
    }

    /// `false` means the key is certainly absent.
    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        let (bits, probes) = self.data.split_at(self.data.len() - 1);
        positions(hash(key), probes[0], bits.len() as u64 * 8)
            .all(|bit| bits[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(n: u32, bits_per_key: u32) -> Filter {
        let hashes: Vec<u64> = (0..n).map(|i| hash(&i.to_le_bytes())).collect();
        Filter::new(build(&hashes, bits_per_key)).unwrap()
    }

    #[test]
    fn never_reports_a_present_key_as_absent() {
        for n in [0, 1, 7, 100, 10_000] {
            for bits in [1, 4, 10, 64] {
                let f = filter(n, bits);
                assert!(
                    (0..n).all(|i| f.may_contain(&i.to_le_bytes())),
                    "{n} {bits}"
                );
            }
        }
    }

    #[test]
    fn false_positive_rate_is_about_one_percent_at_ten_bits() {
        let f = filter(100_000, 10);
        let hits = (1_000_000u32..1_100_000)
            .filter(|i| f.may_contain(&i.to_le_bytes()))
            .count();
        let rate = hits as f64 / 100_000.0;
        eprintln!("bloom false-positive rate at 10 bits/key: {rate:.4}");
        assert!((0.004..0.015).contains(&rate), "{rate}");
    }

    #[test]
    fn rejects_malformed_filters() {
        for bad in [vec![], vec![3], vec![0, 0], vec![0, 31]] {
            assert!(Filter::new(bad.clone()).is_err(), "{bad:?}");
        }
    }
}
