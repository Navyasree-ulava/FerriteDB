//! Any records, correctly framed, as the MANIFEST of a database being opened.
#![no_main]

use std::path::Path;
use std::sync::Arc;

use ferrite_core::fs::{FileSystem, MemFs};
use ferrite_lsm::version_set::VersionSet;
use ferrite_wal::LogWriter;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|records: Vec<Vec<u8>>| {
    let fs = Arc::new(MemFs::new());
    let dir = Path::new("/db");
    fs.create_dir_all(dir).unwrap();
    let mut manifest = LogWriter::new(fs.create(&dir.join("MANIFEST-000001")).unwrap());
    for record in &records {
        manifest.add_record(record).unwrap();
    }
    fs.create(&dir.join("CURRENT"))
        .unwrap()
        .append(b"MANIFEST-000001\n")
        .unwrap();
    let _ = VersionSet::recover(fs, dir);
});
