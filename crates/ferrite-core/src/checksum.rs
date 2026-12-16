//! CRC32C (Castagnoli) checksums.
//!
//! Every persisted record and block carries a CRC32C. It is computed with the
//! SSE4.2 (x86_64) or ARMv8 CRC (aarch64) instructions when the CPU has them,
//! detected at run time, and otherwise (and always under Miri) with a portable
//! slicing-by-8 software implementation. All paths return identical values.
//!
//! This is the only module outside `ferrite-memtable` that may use `unsafe`,
//! and only to call the hardware implementations after feature detection.

const POLY: u32 = 0x82f6_3b78; // reflected Castagnoli polynomial

const TABLES: [[u32; 256]; 8] = build_tables();

const fn build_tables() -> [[u32; 256]; 8] {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut k = 0;
        while k < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            k += 1;
        }
        t[0][i] = crc;
        i += 1;
    }
    let mut i = 0;
    while i < 256 {
        let mut s = 1;
        while s < 8 {
            let prev = t[s - 1][i];
            t[s][i] = (prev >> 8) ^ t[0][(prev & 0xff) as usize];
            s += 1;
        }
        i += 1;
    }
    t
}

/// Extends a running CRC32C with `data`. Start with `crc = 0`.
pub fn extend(crc: u32, data: &[u8]) -> u32 {
    match extend_hardware(crc, data) {
        Some(crc) => crc,
        None => extend_software(crc, data),
    }
}

/// [`extend`] using CRC instructions, or `None` if this CPU has none.
#[cfg(all(target_arch = "x86_64", not(miri)))]
#[inline]
fn extend_hardware(crc: u32, data: &[u8]) -> Option<u32> {
    if !std::arch::is_x86_feature_detected!("sse4.2") {
        return None;
    }
    // SAFETY: `extend_sse42` requires only the SSE4.2 target feature, and the
    // check above established that the running CPU supports it.
    Some(unsafe { extend_sse42(crc, data) })
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
#[target_feature(enable = "sse4.2")]
fn extend_sse42(crc: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};

    let (chunks, rest) = data.as_chunks::<8>();
    let mut wide = u64::from(!crc);
    for c in chunks {
        wide = _mm_crc32_u64(wide, u64::from_le_bytes(*c));
    }
    // The instruction zero-extends its 32-bit result, so this is lossless.
    let mut crc = wide as u32;
    for &b in rest {
        crc = _mm_crc32_u8(crc, b);
    }
    !crc
}

/// [`extend`] using CRC instructions, or `None` if this CPU has none.
#[cfg(all(target_arch = "aarch64", not(miri)))]
#[inline]
fn extend_hardware(crc: u32, data: &[u8]) -> Option<u32> {
    if !std::arch::is_aarch64_feature_detected!("crc") {
        return None;
    }
    // SAFETY: `extend_armv8` requires only the `crc` target feature, and the
    // check above established that the running CPU supports it.
    Some(unsafe { extend_armv8(crc, data) })
}

#[cfg(all(target_arch = "aarch64", not(miri)))]
#[target_feature(enable = "crc")]
fn extend_armv8(crc: u32, data: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd};

    let (chunks, rest) = data.as_chunks::<8>();
    let mut crc = !crc;
    for c in chunks {
        crc = __crc32cd(crc, u64::from_le_bytes(*c));
    }
    for &b in rest {
        crc = __crc32cb(crc, b);
    }
    !crc
}

#[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
#[inline]
fn extend_hardware(_crc: u32, _data: &[u8]) -> Option<u32> {
    None
}

/// Portable slicing-by-8 implementation of [`extend`].
fn extend_software(crc: u32, data: &[u8]) -> u32 {
    let mut crc = !crc;
    let (chunks, rest) = data.as_chunks::<8>();
    for c in chunks {
        let lo = crc ^ u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
        crc = TABLES[7][(lo & 0xff) as usize]
            ^ TABLES[6][((lo >> 8) & 0xff) as usize]
            ^ TABLES[5][((lo >> 16) & 0xff) as usize]
            ^ TABLES[4][(lo >> 24) as usize]
            ^ TABLES[3][c[4] as usize]
            ^ TABLES[2][c[5] as usize]
            ^ TABLES[1][c[6] as usize]
            ^ TABLES[0][c[7] as usize];
    }
    for &b in rest {
        crc = (crc >> 8) ^ TABLES[0][((crc ^ u32::from(b)) & 0xff) as usize];
    }
    !crc
}

/// CRC32C of `data`.
pub fn crc32c(data: &[u8]) -> u32 {
    extend(0, data)
}

const MASK_DELTA: u32 = 0xa282_ead8;

/// Masks a CRC before storing it.
///
/// Computing the CRC of a string that itself contains embedded CRCs is
/// problematic, so stored checksums are rotated and offset (the same scheme
/// as LevelDB). Always store `mask(crc)` and compare with `unmask`.
#[inline]
pub fn mask(crc: u32) -> u32 {
    crc.rotate_right(15).wrapping_add(MASK_DELTA)
}

/// Inverse of [`mask`].
#[inline]
pub fn unmask(masked: u32) -> u32 {
    masked.wrapping_sub(MASK_DELTA).rotate_left(15)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bitwise reference implementation to cross-check the sliced tables.
    fn reference(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &b in data {
            crc ^= u32::from(b);
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ POLY
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn known_vectors() {
        let ascending: Vec<u8> = (0u8..32).collect();
        let vectors: [(&[u8], u32); 5] = [
            // Standard check value for CRC-32C.
            (b"123456789", 0xe306_9283),
            (b"", 0),
            // RFC 3720 (iSCSI) B.4 test vectors.
            (&[0u8; 32], 0x8a91_36aa),
            (&[0xffu8; 32], 0x62a8_ab43),
            (&ascending, 0x46dd_794e),
        ];
        for (data, expected) in vectors {
            assert_eq!(crc32c(data), expected);
            assert_eq!(extend_software(0, data), expected);
            if let Some(actual) = extend_hardware(0, data) {
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn hardware_matches_software() {
        if extend_hardware(0, &[]).is_none() {
            return; // no CRC instructions here, or running under Miri
        }
        let hardware = |crc, data: &[u8]| extend_hardware(crc, data).unwrap();
        let buf: Vec<u8> = (0..316u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for offset in 0..8 {
            for len in 0..=300 {
                let data = &buf[offset..offset + len];
                let expected = extend_software(0, data);
                assert_eq!(hardware(0, data), expected, "offset {offset} len {len}");
                for seed in [1, 0xe306_9283, u32::MAX] {
                    assert_eq!(hardware(seed, data), extend_software(seed, data));
                }
                // Every split point, at one unaligned offset (all would be slow).
                let splits = if offset == 3 { 0..len + 1 } else { 0..0 };
                for split in splits {
                    let (a, b) = data.split_at(split);
                    let (hw_a, sw_a) = (hardware(0, a), extend_software(0, a));
                    assert_eq!(hardware(hw_a, b), expected);
                    // A running CRC can move between the two implementations.
                    assert_eq!(hardware(sw_a, b), expected);
                    assert_eq!(extend_software(hw_a, b), expected);
                }
            }
        }
    }

    #[test]
    fn matches_reference_and_is_incremental() {
        let data: Vec<u8> = (0..1000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for len in [0, 1, 7, 8, 9, 63, 64, 65, 999, 1000] {
            assert_eq!(crc32c(&data[..len]), reference(&data[..len]), "len {len}");
        }
        let split = extend(crc32c(&data[..333]), &data[333..]);
        assert_eq!(split, crc32c(&data));
    }

    #[test]
    fn mask_roundtrip() {
        for crc in [0u32, 1, 0xe306_9283, u32::MAX] {
            assert_ne!(mask(crc), crc);
            assert_eq!(unmask(mask(crc)), crc);
        }
    }
}
