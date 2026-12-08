//! Reading blocks: validation and iteration.

use std::cmp::Ordering;
use std::sync::Arc;

use ferrite_core::coding::{decode_fixed32, decode_varint32};
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::compare_internal_keys;
use ferrite_core::{Error, Result};

/// A decoded, validated block, shared by iterators.
#[derive(Debug)]
pub struct Block {
    data: Vec<u8>,
    /// Offset of the restart array (= end of the entries).
    restart_offset: usize,
    num_restarts: usize,
}

impl Block {
    /// Validates the restart array of a block's contents.
    pub fn new(data: Vec<u8>) -> Result<Block> {
        let bad = || Error::corruption("malformed block restart array");
        if data.len() < 4 {
            return Err(bad());
        }
        let num_restarts = decode_fixed32(&data[data.len() - 4..]).ok_or_else(bad)? as usize;
        let max_restarts = (data.len() - 4) / 4;
        if num_restarts == 0 || num_restarts > max_restarts {
            return Err(bad());
        }
        let restart_offset = data.len() - 4 - 4 * num_restarts;
        let block = Block {
            data,
            restart_offset,
            num_restarts,
        };
        for i in 0..num_restarts {
            if block.restart_point(i) > restart_offset {
                return Err(bad());
            }
        }
        Ok(block)
    }

    fn restart_point(&self, i: usize) -> usize {
        let at = self.restart_offset + 4 * i;
        decode_fixed32(&self.data[at..at + 4]).expect("validated in Block::new") as usize
    }

    /// Size of the block contents in bytes.
    pub fn size(&self) -> usize {
        self.data.len()
    }
}

/// Iterator over one block's entries.
#[derive(Debug)]
pub struct BlockIter {
    block: Arc<Block>,
    /// Offset of the current entry; `restart_offset` when not valid.
    current: usize,
    /// Offset of the entry after the current one.
    next_offset: usize,
    key: Vec<u8>,
    value: (usize, usize),
    err: Option<Error>,
}

impl BlockIter {
    /// Creates an unpositioned iterator.
    pub fn new(block: Arc<Block>) -> Self {
        let end = block.restart_offset;
        BlockIter {
            block,
            current: end,
            next_offset: end,
            key: Vec::new(),
            value: (0, 0),
            err: None,
        }
    }

    fn invalidate(&mut self) {
        self.current = self.block.restart_offset;
    }

    fn fail(&mut self, msg: &'static str) {
        self.err = Some(Error::corruption(msg));
        self.invalidate();
    }

    /// Decodes the entry at `next_offset`, or invalidates at the end.
    fn parse_next(&mut self) {
        let end = self.block.restart_offset;
        let offset = self.next_offset;
        if offset >= end {
            self.invalidate();
            return;
        }
        let data = &self.block.data[..end];
        let mut p = offset;
        let mut read = || -> Option<usize> {
            let (v, n) = decode_varint32(&data[p..])?;
            p += n;
            Some(v as usize)
        };
        let (Some(shared), Some(unshared), Some(value_len)) = (read(), read(), read()) else {
            return self.fail("truncated block entry header");
        };
        let key_end = p.checked_add(unshared);
        let value_end = key_end.and_then(|k| k.checked_add(value_len));
        match (key_end, value_end) {
            (Some(key_end), Some(value_end)) if shared <= self.key.len() && value_end <= end => {
                self.key.truncate(shared);
                self.key.extend_from_slice(&data[p..key_end]);
                self.value = (key_end, value_end);
                self.current = offset;
                self.next_offset = value_end;
            }
            _ => self.fail("block entry out of bounds"),
        }
    }

    fn seek_to_restart(&mut self, index: usize) {
        self.key.clear();
        self.next_offset = self.block.restart_point(index);
        self.parse_next();
    }
}

impl InternalIterator for BlockIter {
    fn valid(&self) -> bool {
        self.err.is_none() && self.current < self.block.restart_offset
    }

    fn seek_to_first(&mut self) {
        if self.err.is_none() {
            self.seek_to_restart(0);
        }
    }

    fn seek(&mut self, target: &[u8]) {
        if self.err.is_some() {
            return;
        }
        // Binary search for the last restart point whose key is < target.
        let (mut left, mut right) = (0, self.block.num_restarts - 1);
        while left < right {
            let mid = (left + right).div_ceil(2);
            self.seek_to_restart(mid);
            if !self.valid() {
                return; // corruption already recorded
            }
            if compare_internal_keys(&self.key, target) == Ordering::Less {
                left = mid;
            } else {
                right = mid - 1;
            }
        }
        self.seek_to_restart(left);
        while self.valid() && compare_internal_keys(&self.key, target) == Ordering::Less {
            self.next();
        }
    }

    fn next(&mut self) {
        debug_assert!(self.valid());
        self.parse_next();
    }

    fn key(&self) -> &[u8] {
        debug_assert!(self.valid());
        &self.key
    }

    fn value(&self) -> &[u8] {
        debug_assert!(self.valid());
        &self.block.data[self.value.0..self.value.1]
    }

    fn status(&self) -> Result<()> {
        match &self.err {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }
}
