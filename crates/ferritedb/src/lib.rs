//! FerriteDB: an embedded LSM-tree key-value store.
//!
//! This is the public API crate. Engine internals live in the `ferrite-*`
//! crates and are not part of the stable surface.
//!
//! ```
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! # let dir = tempfile::tempdir().unwrap();
//! let db = Db::open(dir.path(), Options::default())?;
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
//! ```
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! # let dir = tempfile::tempdir().unwrap();
//! let db = Db::open(dir.path(), Options::default())?;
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
//! ```
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! # let dir = tempfile::tempdir().unwrap();
//! let db = Db::open(dir.path(), Options::default())?;
//! let mut txn = db.transaction();
//! if txn.get_for_update(b"key")?.is_none() {
//!     txn.put(b"key", b"first");
//! }
//! txn.commit()?;
//! # Ok(())
//! # }
//! ```
//!
//! Large values can be kept out of the LSM tree, in blob files, so that
//! compactions move small pointers instead of the values. This is off by
//! default; see [`Options::blob_value_threshold`], including what it means
//! for opening the database with an older build:
//!
//! ```
//! use ferritedb::{Db, Options};
//!
//! # fn main() -> ferritedb::Result<()> {
//! # let dir = tempfile::tempdir().unwrap();
//! let mut options = Options::default();
//! options.blob_value_threshold = Some(4096);
//! let db = Db::open(dir.path(), options)?;
//! db.put(b"large", vec![7; 1 << 20])?;
//! println!("{} blob files", db.stats().blob_files);
//! # Ok(())
//! # }
//! ```
//!
//! A [`WriteBatch`] applies several writes together, all or none, and
//! [`Db::scan`] reads a range of keys in order:
//!
//! ```
//! use ferritedb::{Db, Options, WriteBatch};
//!
//! # fn main() -> ferritedb::Result<()> {
//! # let dir = tempfile::tempdir().unwrap();
//! let db = Db::open(dir.path(), Options::default())?;
//! let mut batch = WriteBatch::new();
//! batch.put("fruit:apple", "3").put("fruit:mango", "5").put("tool:saw", "1");
//! db.write(&batch)?;
//!
//! let mut fruits = Vec::new();
//! for item in db.scan("fruit:".."fruit;")? {
//!     let (key, _count) = item?;
//!     fruits.push(key);
//! }
//! assert_eq!(fruits, [b"fruit:apple".to_vec(), b"fruit:mango".to_vec()]);
//! # Ok(())
//! # }
//! ```
//!
//! If a database no longer opens, [`repair`] copies what can be read into a
//! new one:
//!
//! ```
//! use ferritedb::{Db, Options, repair};
//!
//! # fn main() -> ferritedb::Result<()> {
//! # let dir = tempfile::tempdir().unwrap();
//! # let (old, new) = (dir.path().join("old"), dir.path().join("new"));
//! # Db::open(&old, Options::default())?.put("key", "value")?;
//! let report = repair(&old, &new, Options::default())?;
//! assert_eq!(report.keys, 1);
//! assert!(report.problems.is_empty());
//! # Ok(())
//! # }
//! ```
//!
//! Longer programs are in `crates/ferritedb/examples`.

pub use ferrite_core::fs::{CrashMode, Fault, FaultKind, FileSystem, MemFs, StdFs};
pub use ferrite_core::{Error, Result};
pub use ferrite_lsm::{
    BatchEntry, CompressionType, Db, DbIterator, Durability, LevelStats, Options, RecoveryMode,
    RepairReport, Snapshot, Stats, Transaction, TxnIterator, WriteBatch, repair, repair_with_fs,
};
