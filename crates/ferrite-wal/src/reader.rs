//! Reads records back from a log file during recovery.

use std::ops::Range;

use ferrite_core::fs::SequentialFile;
use ferrite_core::{Error, Result, checksum};

use crate::{BLOCK_SIZE, HEADER_SIZE, RecordType, RecoveryMode};

/// One fragment as read from disk.
enum Physical {
    Fragment(RecordType, Range<usize>),
    /// Clean end of file.
    Eof,
    /// A damaged fragment. `tail` is true when nothing but zeros or EOF
    /// follows it, which is what a crash in the middle of a write leaves.
    Bad {
        reason: &'static str,
        tail: bool,
    },
}

/// Reassembles logical records, verifying every fragment's checksum.
#[derive(Debug)]
pub struct LogReader {
    file: Box<dyn SequentialFile>,
    mode: RecoveryMode,
    /// The current block (shorter than `BLOCK_SIZE` only for the last one).
    block: Vec<u8>,
    pos: usize,
    /// Set once a short read showed this is the last block.
    eof: bool,
    /// Damaged records skipped or tolerated so far.
    corruptions: u64,
}

impl LogReader {
    /// Reads `file` from its beginning using `mode` to handle damage.
    pub fn new(file: Box<dyn SequentialFile>, mode: RecoveryMode) -> Self {
        LogReader {
            file,
            mode,
            block: Vec::with_capacity(BLOCK_SIZE),
            pos: 0,
            eof: false,
            corruptions: 0,
        }
    }

    /// Number of damaged records that were tolerated or skipped.
    pub fn corruptions(&self) -> u64 {
        self.corruptions
    }

    /// The next complete record, `None` at the end of the log, or
    /// `Error::Corruption` if the recovery mode does not allow the damage.
    pub fn read_record(&mut self) -> Result<Option<Vec<u8>>> {
        let mut scratch = Vec::new();
        let mut in_record = false;
        loop {
            match self.read_physical()? {
                Physical::Fragment(ty, range) => match ty {
                    RecordType::Full => {
                        if in_record {
                            self.report("record missing its last fragment", false)?;
                        }
                        return Ok(Some(self.block[range].to_vec()));
                    }
                    RecordType::First => {
                        if in_record {
                            self.report("record missing its last fragment", false)?;
                        }
                        scratch.clear();
                        scratch.extend_from_slice(&self.block[range]);
                        in_record = true;
                    }
                    RecordType::Middle | RecordType::Last if !in_record => {
                        self.report("fragment without a first fragment", false)?;
                    }
                    RecordType::Middle => scratch.extend_from_slice(&self.block[range]),
                    RecordType::Last => {
                        scratch.extend_from_slice(&self.block[range]);
                        return Ok(Some(scratch));
                    }
                },
                Physical::Eof => {
                    if in_record {
                        self.report("log ends inside a record", true)?;
                    }
                    return Ok(None);
                }
                Physical::Bad { reason, tail } => {
                    self.report(reason, tail)?;
                    if tail {
                        return Ok(None);
                    }
                    in_record = false;
                    scratch.clear();
                }
            }
        }
    }

    /// Applies the recovery mode to a damaged record.
    fn report(&mut self, reason: &'static str, tail: bool) -> Result<()> {
        let tolerated = match self.mode {
            RecoveryMode::AbsoluteConsistency => false,
            RecoveryMode::TolerateCorruptedTail => tail,
            RecoveryMode::SkipAnyCorrupted => true,
        };
        if tolerated {
            self.corruptions += 1;
            Ok(())
        } else {
            Err(Error::corruption(format!("write-ahead log: {reason}")))
        }
    }

    /// Fills `block` with the next block of the file.
    fn read_block(&mut self) -> Result<()> {
        self.block.resize(BLOCK_SIZE, 0);
        let mut filled = 0;
        while filled < BLOCK_SIZE {
            let n = self.file.read(&mut self.block[filled..])?;
            if n == 0 {
                self.eof = true;
                break;
            }
            filled += n;
        }
        self.block.truncate(filled);
        self.pos = 0;
        Ok(())
    }

    /// Whether everything after `from` in the current block is zero and no
    /// further block exists.
    fn only_zeros_follow(&self, from: usize) -> bool {
        self.eof
            && self.block[from.min(self.block.len())..]
                .iter()
                .all(|&b| b == 0)
    }

    fn read_physical(&mut self) -> Result<Physical> {
        loop {
            let remaining = self.block.len() - self.pos;
            if remaining < HEADER_SIZE {
                if !self.eof {
                    // Trailing bytes are the writer's zero padding.
                    self.read_block()?;
                    continue;
                }
                if remaining == 0 || self.only_zeros_follow(self.pos) {
                    self.pos = self.block.len();
                    return Ok(Physical::Eof);
                }
                self.pos = self.block.len();
                return Ok(Physical::Bad {
                    reason: "truncated fragment header",
                    tail: true,
                });
            }

            let header = &self.block[self.pos..self.pos + HEADER_SIZE];
            let stored_crc = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
            let len = usize::from(u16::from_le_bytes([header[4], header[5]]));
            let ty_byte = header[6];
            let start = self.pos + HEADER_SIZE;
            let end = start + len;

            if ty_byte == 0 && len == 0 && stored_crc == 0 {
                // A zeroed region: preallocated or never-written space.
                let tail = self.only_zeros_follow(self.pos);
                self.pos = self.block.len();
                if tail {
                    return Ok(Physical::Eof);
                }
                return Ok(Physical::Bad {
                    reason: "zeroed region inside the log",
                    tail: false,
                });
            }
            if end > self.block.len() {
                let tail = self.eof;
                self.pos = self.block.len();
                return Ok(Physical::Bad {
                    reason: "fragment extends past its block",
                    tail,
                });
            }
            let actual = checksum::extend(checksum::crc32c(&[ty_byte]), &self.block[start..end]);
            if checksum::unmask(stored_crc) != actual {
                // The length cannot be trusted either; drop the rest of the block.
                let tail = self.only_zeros_follow(end);
                self.pos = self.block.len();
                return Ok(Physical::Bad {
                    reason: "fragment checksum mismatch",
                    tail,
                });
            }
            let Ok(ty) = RecordType::try_from(ty_byte) else {
                self.pos = self.block.len();
                return Ok(Physical::Bad {
                    reason: "unknown fragment type",
                    tail: false,
                });
            };
            self.pos = end;
            return Ok(Physical::Fragment(ty, start..end));
        }
    }
}
