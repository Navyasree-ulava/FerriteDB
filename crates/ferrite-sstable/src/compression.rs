//! LZ4 compression of data blocks.
//!
//! A compressed block is the decompressed length as a little-endian `u32`,
//! followed by one raw LZ4 block.

use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};

/// Largest block that is compressed, and so the largest length a reader
/// accepts. A block only gets this big by holding a huge entry.
pub(crate) const MAX_DECOMPRESSED_SIZE: usize = 64 << 20;

/// No LZ4 block expands by more than this: one byte of a length run adds at
/// most 255 bytes of output.
const MAX_EXPANSION: usize = 255;

const PREFIX: usize = 4;

/// Returns the stored form of `raw`, or `None` if it should be stored raw
/// because compression saves less than 12.5% or the block is too large.
pub(crate) fn compress(raw: &[u8]) -> Option<Vec<u8>> {
    if raw.len() > MAX_DECOMPRESSED_SIZE {
        return None;
    }
    let mut out = vec![0u8; PREFIX + get_maximum_output_size(raw.len())];
    out[..PREFIX].copy_from_slice(&u32::try_from(raw.len()).ok()?.to_le_bytes());
    let n = compress_into(raw, &mut out[PREFIX..]).ok()?;
    out.truncate(PREFIX + n);
    (out.len() <= raw.len() - raw.len().div_ceil(8)).then_some(out)
}

/// Decodes what [`compress`] produced. The input is untrusted even though its
/// checksum matched: the claimed length is validated before it is allocated.
pub(crate) fn decompress(stored: &[u8]) -> Result<Vec<u8>, &'static str> {
    let (prefix, data) = stored
        .split_first_chunk::<PREFIX>()
        .ok_or("compressed block is too short")?;
    let len = u32::from_le_bytes(*prefix) as usize;
    if len > MAX_DECOMPRESSED_SIZE || len > data.len().saturating_mul(MAX_EXPANSION) {
        return Err("compressed block length is implausible");
    }
    let mut out = vec![0u8; len];
    match decompress_into(data, &mut out) {
        Ok(n) if n == len => Ok(out),
        Ok(_) => Err("compressed block is shorter than its recorded length"),
        Err(_) => Err("compressed block is malformed"),
    }
}
