//! Any bytes as the contents of a table block, read every way a block is read.
#![no_main]

use std::sync::Arc;

use ferrite_core::iter::InternalIterator;
use ferrite_sstable::{Block, BlockIter};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: (Vec<u8>, Vec<u8>)| {
    let (contents, mut target) = input;
    // A seek target is an internal key: a user key and an 8-byte trailer.
    target.extend_from_slice(&[0; 8]);
    let Ok(block) = Block::new(contents) else {
        return;
    };
    let mut it = BlockIter::new(Arc::new(block));
    it.seek_to_first();
    while it.valid() {
        it.next();
    }
    let _ = it.status();
    it.seek(&target);
    if it.valid() {
        it.next();
    }
});
