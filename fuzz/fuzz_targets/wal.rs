//! Any bytes as a log file.
#![no_main]

use std::path::Path;

use ferrite_core::fs::{FileSystem, MemFs};
use ferrite_wal::{LogReader, RecoveryMode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let fs = MemFs::new();
    fs.create_dir_all(Path::new("/d")).unwrap();
    let path = Path::new("/d/log");
    fs.create(path).unwrap().append(data).unwrap();
    for mode in [
        RecoveryMode::AbsoluteConsistency,
        RecoveryMode::TolerateCorruptedTail,
        RecoveryMode::SkipAnyCorrupted,
    ] {
        let mut reader = LogReader::new(fs.open_sequential(path).unwrap(), mode);
        while let Ok(Some(_)) = reader.read_record() {}
    }
});
