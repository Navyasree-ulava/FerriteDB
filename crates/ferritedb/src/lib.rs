//! FerriteDB: an embedded LSM-tree key-value store.
//!
//! This is the public API crate. Engine internals live in the `ferrite-*`
//! crates and are not part of the stable surface.
//!
//! > **Status:** Phase 0. [`Options`], [`Durability`] and [`WriteBatch`]
//! > define the API shape; `Db` itself (open, get, put, delete, scan) arrives
//! > in Phase 1.
//!
//! # Planned API (Phase 1)
//!
//! ```text
//! let db = Db::open("path/to/db", Options::default())?;
//! db.put(b"key", b"value")?;
//! assert_eq!(db.get(b"key")?.as_deref(), Some(&b"value"[..]));
//! db.delete(b"key")?;
//! for entry in db.scan(b"a".to_vec()..b"m".to_vec())? { let (k, v) = entry?; }
//! ```

mod batch;
mod options;

pub use batch::{BatchOp, WriteBatch};
pub use ferrite_core::{Error, Result};
pub use options::{Durability, Options};
