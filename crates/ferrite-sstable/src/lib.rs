//! Sorted string table (SSTable) format.
//!
//! An SSTable is an immutable file of internal-key/value pairs in sorted order.
//!
//! # Layout (format version 1)
//!
//! ```text
//! +-------------------+
//! | data block 0      |  entries, prefix-compressed, with restart points
//! | ...               |
//! | data block N      |
//! | filter block      |  bloom filter over user keys (optional)
//! | metaindex block   |  name -> handle of meta blocks (the filter)
//! | index block       |  last key of each data block -> its BlockHandle
//! | footer (56 bytes) |  metaindex + index handles, version, crc, magic
//! +-------------------+
//! ```
//!
//! Every block is followed by a 5-byte trailer: a compression type byte and
//! a masked CRC32C over the block contents plus that byte.
//!
//! Data blocks may be LZ4-compressed, each on its own (see
//! [`CompressionType`]); all other blocks are always stored raw. The checksum
//! and the block handle cover the bytes as stored.
//!
//! Inside a data block, each entry stores only the suffix of its key that
//! differs from the previous key. Every `restart_interval` entries the full
//! key is stored and its offset recorded, so a lookup binary-searches the
//! restart points and then scans at most `restart_interval` entries.

use ferrite_core::coding::{decode_varint64, put_varint64};

mod block;
mod block_builder;
mod bloom;
pub mod compression;
mod footer;
mod table;
mod table_builder;

pub use block::{Block, BlockIter};
pub use block_builder::BlockBuilder;
pub use footer::{FOOTER_SIZE, Footer};
pub use table::{Table, TableIter};
pub use table_builder::{TableBuilder, TableOptions, TableProperties};

#[cfg(test)]
mod format_tests;

/// Magic number at the end of every FerriteDB SSTable ("FERRITE1" in ASCII).
pub const MAGIC: u64 = u64::from_le_bytes(*b"FERRITE1");

/// Current on-disk format version, written into the footer.
pub const FORMAT_VERSION: u32 = 1;

/// Bytes after each block: compression type (1) + masked crc32c (4).
pub const BLOCK_TRAILER_SIZE: usize = 5;

/// Default uncompressed data block size target.
pub const DEFAULT_BLOCK_SIZE: usize = 4 * 1024;

/// Default number of entries between full-key restart points.
pub const DEFAULT_RESTART_INTERVAL: usize = 16;

/// Name of the bloom filter in the metaindex block.
const FILTER_NAME: &[u8] = b"filter.bloom";

/// Default bloom filter size; about a 1% false-positive rate.
pub const DEFAULT_BLOOM_BITS_PER_KEY: u32 = 10;

/// A cache of data blocks that have passed their checksum, shared by tables.
pub type BlockCache = ferrite_cache::Cache<std::sync::Arc<Block>>;

/// Compression applied to a block. Values are part of the on-disk format.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
#[repr(u8)]
pub enum CompressionType {
    /// Stored as is.
    #[default]
    None = 0,
    /// LZ4 block compression: the decompressed length as a little-endian
    /// `u32`, followed by one raw LZ4 block.
    Lz4 = 1,
}

impl TryFrom<u8> for CompressionType {
    type Error = u8;

    fn try_from(v: u8) -> Result<Self, u8> {
        match v {
            0 => Ok(CompressionType::None),
            1 => Ok(CompressionType::Lz4),
            other => Err(other),
        }
    }
}

/// Location of a block inside an SSTable file (excluding its trailer).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct BlockHandle {
    /// Byte offset of the block from the start of the file.
    pub offset: u64,
    /// Length of the block contents in bytes.
    pub size: u64,
}

impl BlockHandle {
    /// Upper bound on the encoded size of a handle (two 10-byte varints).
    pub const MAX_ENCODED_LEN: usize = 20;

    /// Appends the varint encoding of this handle.
    pub fn encode_to(&self, dst: &mut Vec<u8>) {
        put_varint64(dst, self.offset);
        put_varint64(dst, self.size);
    }

    /// Decodes a handle from the front of `src`, returning it and the bytes consumed.
    pub fn decode_from(src: &[u8]) -> Option<(Self, usize)> {
        let (offset, a) = decode_varint64(src)?;
        let (size, b) = decode_varint64(&src[a..])?;
        Some((BlockHandle { offset, size }, a + b))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_handle_roundtrip() {
        for h in [
            BlockHandle::default(),
            BlockHandle {
                offset: 4096,
                size: 4000,
            },
            BlockHandle {
                offset: u64::MAX,
                size: u64::MAX,
            },
        ] {
            let mut buf = Vec::new();
            h.encode_to(&mut buf);
            assert!(buf.len() <= BlockHandle::MAX_ENCODED_LEN);
            assert_eq!(BlockHandle::decode_from(&buf), Some((h, buf.len())));
            assert_eq!(BlockHandle::decode_from(&buf[..buf.len() - 1]), None);
        }
    }

    #[test]
    fn compression_type_roundtrip() {
        for c in [CompressionType::None, CompressionType::Lz4] {
            assert_eq!(CompressionType::try_from(c as u8), Ok(c));
        }
        assert!(CompressionType::try_from(9).is_err());
    }

    #[test]
    fn magic_spells_name() {
        assert_eq!(&MAGIC.to_le_bytes(), b"FERRITE1");
    }
}
