//! A table with a good footer and good block checksums around any contents.
#![no_main]

use std::path::Path;

use ferrite_core::checksum;
use ferrite_core::fs::{FileSystem, MemFs};
use ferrite_core::iter::InternalIterator;
use ferrite_sstable::{BlockHandle, Footer, Table};
use libfuzzer_sys::fuzz_target;

/// Appends a block and its trailer (type, masked CRC32C).
fn block(file: &mut Vec<u8>, contents: &[u8], ty: u8) -> BlockHandle {
    let handle = BlockHandle {
        offset: file.len() as u64,
        size: contents.len() as u64,
    };
    let crc = checksum::mask(checksum::extend(checksum::crc32c(contents), &[ty]));
    file.extend_from_slice(contents);
    file.push(ty);
    file.extend_from_slice(&crc.to_le_bytes());
    handle
}

fuzz_target!(|input: (Vec<u8>, u8, Vec<u8>, Vec<u8>, Vec<u8>)| {
    let (data, data_type, metaindex, index, mut target) = input;
    let mut file = Vec::new();
    block(&mut file, &data, data_type);
    let metaindex = block(&mut file, &metaindex, 0);
    let index = block(&mut file, &index, 0);
    file.extend_from_slice(&Footer { metaindex, index }.encode());

    let fs = MemFs::new();
    fs.create_dir_all(Path::new("/d")).unwrap();
    let path = Path::new("/d/t.sst");
    fs.create(path).unwrap().append(&file).unwrap();
    let Ok(table) = Table::open(fs.open_random_access(path).unwrap(), 1) else {
        return;
    };
    let _ = table.may_contain(&target);
    target.extend_from_slice(&[0; 8]);
    let _ = table.seek_entry(&target);
    let mut it = table.iter();
    it.seek_to_first();
    let mut steps = 0;
    // An index may name one block many times over.
    while it.valid() && steps < 10_000 {
        it.next();
        steps += 1;
    }
    let _ = it.status();
});
