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
//! A [`Snapshot`] reads as of the moment it was taken, however long it is
//! held:
//!
//! ```no_run
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! let db = Db::open("path/to/db", Options::default())?;
//! db.put(b"key", b"old")?;
//! let snapshot = db.snapshot();
//! db.put(b"key", b"new")?;
//! assert_eq!(snapshot.get(b"key")?.as_deref(), Some(&b"old"[..]));
//! for item in snapshot.scan::<&[u8]>(..)? {
//!     let (key, value) = item?;
//!     println!("{key:?} = {value:?}");
//! }
//! # Ok(())
//! # }
//! ```
//!
//! A snapshot borrows the database and cannot outlive it:
//!
//! ```compile_fail
//! use ferritedb::{Db, Options, Snapshot};
//!
//! fn outlive() -> Snapshot<'static> {
//!     let db = Db::open("path/to/db", Options::default()).unwrap();
//!     db.snapshot() // error[E0515]: the snapshot borrows the local `db`
//! }
//! ```
//!
//! A [`Transaction`] reads from a snapshot and commits its writes atomically,
//! or fails with [`Error::Conflict`] if someone else wrote the same keys
//! first. See its documentation for a retry loop, and for write skew and
//! [`Transaction::get_for_update`].
//!
//! ```no_run
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! let db = Db::open("path/to/db", Options::default())?;
//! let mut txn = db.transaction();
//! if txn.get_for_update(b"key")?.is_none() {
//!     txn.put(b"key", b"first");
//! }
//! txn.commit()?;
//! # Ok(())
//! # }
//! ```
//!
//! Status: Phases 0 to 4 are done (snapshots and optimistic transactions
//! included). See `docs/ROADMAP.md`.

pub use ferrite_core::fs::{CrashMode, FileSystem, MemFs, StdFs};
pub use ferrite_core::{Error, Result};
pub use ferrite_lsm::{
    BatchEntry, CompressionType, Db, DbIterator, Durability, LevelStats, Options, RecoveryMode,
    Snapshot, Stats, Transaction, TxnIterator, WriteBatch,
};
