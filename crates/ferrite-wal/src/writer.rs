//! Appends records to a log file.

use ferrite_core::Result;
use ferrite_core::checksum;
use ferrite_core::fs::WritableFile;

use crate::{BLOCK_SIZE, HEADER_SIZE, RecordType};

/// Writes records in the block format described in the crate docs.
#[derive(Debug)]
pub struct LogWriter {
    file: Box<dyn WritableFile>,
    /// Bytes already used in the current block.
    block_offset: usize,
    /// Total bytes appended, for size accounting.
    bytes_written: u64,
}

impl LogWriter {
    /// Wraps a newly created, empty file.
    pub fn new(file: Box<dyn WritableFile>) -> Self {
        LogWriter {
            file,
            block_offset: 0,
            bytes_written: 0,
        }
    }

    /// Appends one logical record. It is not durable until [`sync`](Self::sync).
    pub fn add_record(&mut self, data: &[u8]) -> Result<()> {
        let mut left = data;
        let mut begin = true;
        loop {
            let leftover = BLOCK_SIZE - self.block_offset;
            if leftover < HEADER_SIZE {
                // Too small for a header: zero-fill and switch to a new block.
                if leftover > 0 {
                    self.append(&[0u8; HEADER_SIZE][..leftover])?;
                }
                self.block_offset = 0;
            }
            let available = BLOCK_SIZE - self.block_offset - HEADER_SIZE;
            let fragment = left.len().min(available);
            let end = fragment == left.len();
            let ty = match (begin, end) {
                (true, true) => RecordType::Full,
                (true, false) => RecordType::First,
                (false, true) => RecordType::Last,
                (false, false) => RecordType::Middle,
            };
            self.emit(ty, &left[..fragment])?;
            left = &left[fragment..];
            begin = false;
            if end {
                return Ok(());
            }
        }
    }

    fn emit(&mut self, ty: RecordType, payload: &[u8]) -> Result<()> {
        debug_assert!(self.block_offset + HEADER_SIZE + payload.len() <= BLOCK_SIZE);
        let crc = checksum::extend(checksum::crc32c(&[ty as u8]), payload);
        let mut header = [0u8; HEADER_SIZE];
        header[..4].copy_from_slice(&checksum::mask(crc).to_le_bytes());
        // Fits: payload <= BLOCK_SIZE - HEADER_SIZE < 2^16 (checked in lib tests).
        header[4..6].copy_from_slice(&(payload.len() as u16).to_le_bytes());
        header[6] = ty as u8;
        self.append(&header)?;
        self.append(payload)?;
        self.block_offset += HEADER_SIZE + payload.len();
        Ok(())
    }

    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.file.append(data)?;
        self.bytes_written += data.len() as u64;
        Ok(())
    }

    /// Hands buffered bytes to the OS (survives a process crash, not power loss).
    pub fn flush(&mut self) -> Result<()> {
        self.file.flush()
    }

    /// Makes every record appended so far durable.
    pub fn sync(&mut self) -> Result<()> {
        self.file.sync()
    }

    /// Bytes appended to the file so far, including headers and padding.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
}
