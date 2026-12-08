//! FerriteDB: an embedded LSM-tree key-value store.
//!
//! This is the public API crate. Engine internals live in the `ferrite-*`
//! crates and are not part of the stable surface.
//!
//! ```no_run
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! let db = Db::open("path/to/db", Options::default())?;
//! db.put(b"key", b"value")?;
//! assert_eq!(db.get(b"key")?.as_deref(), Some(&b"value"[..]));
//! db.delete(b"key")?;
//! # Ok(())
//! # }
//! ```
//!
//! Status: Phase 2 (writes are serialized, flushes and compactions run
//! inside the writing call, no snapshot API yet). See `docs/ROADMAP.md`.

pub use ferrite_core::fs::{CrashMode, FileSystem, MemFs, StdFs};
pub use ferrite_core::{Error, Result};
pub use ferrite_lsm::{
    BatchEntry, Db, Durability, LevelStats, Options, RecoveryMode, Stats, WriteBatch,
};
