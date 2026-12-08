//! The fixed-size footer at the end of every table.

use ferrite_core::coding::{decode_fixed32, decode_fixed64};
use ferrite_core::{Error, Result, checksum};

use crate::{BlockHandle, FORMAT_VERSION, MAGIC};

/// Bytes reserved for the two block handles (zero-padded).
const HANDLES_LEN: usize = 2 * BlockHandle::MAX_ENCODED_LEN;

/// Encoded footer length: handles (40) + version (4) + crc (4) + magic (8).
pub const FOOTER_SIZE: usize = HANDLES_LEN + 4 + 4 + 8;

/// Locates the metaindex and index blocks.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Footer {
    /// Handle of the metaindex block.
    pub metaindex: BlockHandle,
    /// Handle of the index block.
    pub index: BlockHandle,
}

impl Footer {
    /// Encodes the footer to exactly [`FOOTER_SIZE`] bytes.
    pub fn encode(&self) -> [u8; FOOTER_SIZE] {
        let mut handles = Vec::with_capacity(HANDLES_LEN);
        self.metaindex.encode_to(&mut handles);
        self.index.encode_to(&mut handles);
        let mut out = [0u8; FOOTER_SIZE];
        out[..handles.len()].copy_from_slice(&handles);
        out[HANDLES_LEN..HANDLES_LEN + 4].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        let crc = checksum::mask(checksum::crc32c(&out[..HANDLES_LEN + 4]));
        out[HANDLES_LEN + 4..HANDLES_LEN + 8].copy_from_slice(&crc.to_le_bytes());
        out[HANDLES_LEN + 8..].copy_from_slice(&MAGIC.to_le_bytes());
        out
    }

    /// Decodes and validates a footer.
    pub fn decode(src: &[u8]) -> Result<Footer> {
        if src.len() != FOOTER_SIZE {
            return Err(Error::corruption("table footer has the wrong size"));
        }
        if decode_fixed64(&src[HANDLES_LEN + 8..]) != Some(MAGIC) {
            return Err(Error::corruption("not a FerriteDB table (bad magic)"));
        }
        let stored = decode_fixed32(&src[HANDLES_LEN + 4..]).unwrap_or(0);
        if checksum::unmask(stored) != checksum::crc32c(&src[..HANDLES_LEN + 4]) {
            return Err(Error::corruption("table footer checksum mismatch"));
        }
        let version = decode_fixed32(&src[HANDLES_LEN..]).unwrap_or(0);
        if version != FORMAT_VERSION {
            return Err(Error::corruption(format!(
                "unsupported table format version {version}"
            )));
        }
        let (metaindex, n) = BlockHandle::decode_from(&src[..HANDLES_LEN])
            .ok_or_else(|| Error::corruption("bad metaindex handle"))?;
        let (index, _) = BlockHandle::decode_from(&src[n..HANDLES_LEN])
            .ok_or_else(|| Error::corruption("bad index handle"))?;
        Ok(Footer { metaindex, index })
    }
}
