//! Helpers shared by the integration suites.

#![allow(dead_code)] // each test binary uses a different subset

use std::collections::BTreeMap;
use std::sync::Arc;

use ferritedb::{Db, FileSystem, MemFs, Options, Result};

/// Database directory used by every suite.
pub const DIR: &str = "/db";

/// What a database should contain.
pub type Model = BTreeMap<Vec<u8>, Vec<u8>>;

pub fn open(fs: &Arc<MemFs>, opts: Options) -> Result<Db> {
    Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, DIR, opts)
}

/// Options small enough that short workloads flush and compact many times.
pub fn small_options(write_buffer_size: usize) -> Options {
    let mut opts = Options::default();
    opts.write_buffer_size = write_buffer_size;
    opts.block_size = 128;
    opts.level0_file_compaction_trigger = 2;
    opts.max_bytes_for_level_base = 2 * 1024;
    opts.level_size_multiplier = 2;
    opts.target_file_size = 1024;
    opts.max_open_tables = 2;
    opts.block_cache_bytes = 4 * 1024;
    opts
}

pub fn contents(db: &Db) -> Result<Model> {
    db.scan::<&[u8]>(..)?.collect()
}
