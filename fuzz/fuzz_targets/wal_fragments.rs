//! Log fragments with correct checksums but any type, length and order, so
//! that record assembly is reached.
#![no_main]

use std::path::Path;

use ferrite_core::checksum;
use ferrite_core::fs::{FileSystem, MemFs};
use ferrite_wal::{LogReader, RecoveryMode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|fragments: Vec<(u8, Vec<u8>)>| {
    let mut log = Vec::new();
    for (ty, payload) in &fragments {
        let payload = &payload[..payload.len().min(u16::MAX as usize)];
        let crc = checksum::mask(checksum::extend(checksum::crc32c(&[*ty]), payload));
        log.extend_from_slice(&crc.to_le_bytes());
        log.extend_from_slice(&(payload.len() as u16).to_le_bytes());
        log.push(*ty);
        log.extend_from_slice(payload);
    }
    let fs = MemFs::new();
    fs.create_dir_all(Path::new("/d")).unwrap();
    let path = Path::new("/d/log");
    fs.create(path).unwrap().append(&log).unwrap();
    for mode in [
        RecoveryMode::AbsoluteConsistency,
        RecoveryMode::SkipAnyCorrupted,
    ] {
        let mut reader = LogReader::new(fs.open_sequential(path).unwrap(), mode);
        while let Ok(Some(_)) = reader.read_record() {}
    }
});
