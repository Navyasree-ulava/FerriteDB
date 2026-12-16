//! Write-ahead log.
//!
//! Every write is appended here before it reaches the memtable, so the
//! memtable can be rebuilt after a crash.
//!
//! # Format
//!
//! The log is a sequence of fixed-size [`BLOCK_SIZE`] blocks. A logical record
//! (an encoded write batch) is split into fragments that never cross a block
//! boundary. Each fragment has a 7-byte header:
//!
//! ```text
//! +-----------+-----------+---------+-------------------+
//! | crc32c: 4 | length: 2 | type: 1 | payload: length   |
//! +-----------+-----------+---------+-------------------+
//! ```
//!
//! `crc32c` is masked (see `ferrite_core::checksum::mask`) and covers the type
//! byte and payload. If fewer than [`HEADER_SIZE`] bytes remain in a block,
//! they are zero-filled and the next fragment starts in the next block.
//!
//! Fixed blocks make recovery robust: a torn or corrupt fragment only loses
//! the rest of its block, and the reader resynchronizes at the next one.
//!
//! # Group commit
//!
//! Concurrent writers queue up in `ferrite-lsm`; one leader merges their
//! batches into a single record and issues a single `fsync`, amortizing the
//! sync cost across the group. The log itself sees one ordinary record per
//! group, so its format does not depend on grouping.

mod reader;
mod writer;

pub use reader::LogReader;
pub use writer::LogWriter;

/// Size of a log block in bytes.
pub const BLOCK_SIZE: usize = 32 * 1024;

/// Size of a fragment header: checksum (4) + length (2) + type (1).
pub const HEADER_SIZE: usize = 4 + 2 + 1;

/// Fragment type, stored in the header. Values are part of the on-disk format.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum RecordType {
    /// The record fits entirely in this fragment.
    Full = 1,
    /// First fragment of a record spanning several blocks.
    First = 2,
    /// A fragment strictly inside a spanning record.
    Middle = 3,
    /// Final fragment of a spanning record.
    Last = 4,
}

impl TryFrom<u8> for RecordType {
    type Error = u8;

    fn try_from(v: u8) -> Result<Self, u8> {
        match v {
            1 => Ok(RecordType::Full),
            2 => Ok(RecordType::First),
            3 => Ok(RecordType::Middle),
            4 => Ok(RecordType::Last),
            other => Err(other),
        }
    }
}

/// What the reader does when it meets a damaged record during recovery.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum RecoveryMode {
    /// Accept a torn record at the very end of the newest log (the expected
    /// result of a crash mid-write) but fail on corruption anywhere else.
    #[default]
    TolerateCorruptedTail,
    /// Fail on any damaged record.
    AbsoluteConsistency,
    /// Skip damaged records and keep going. May lose acknowledged writes;
    /// intended for salvaging data, not normal operation.
    SkipAnyCorrupted,
}

#[cfg(test)]
mod format_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_type_roundtrip() {
        for t in [
            RecordType::Full,
            RecordType::First,
            RecordType::Middle,
            RecordType::Last,
        ] {
            assert_eq!(RecordType::try_from(t as u8), Ok(t));
        }
        // 0 is reserved for zero-filled block padding.
        assert_eq!(RecordType::try_from(0), Err(0));
    }

    #[test]
    fn header_fits_in_block() {
        const { assert!(HEADER_SIZE < BLOCK_SIZE) };
        // The fragment length field is 16 bits.
        const { assert!(BLOCK_SIZE - HEADER_SIZE <= u16::MAX as usize) };
    }
}
