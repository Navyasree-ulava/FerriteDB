//! Core building blocks shared by every FerriteDB crate.
//!
//! This crate deliberately has **no external dependencies**: it defines the
//! on-disk primitives (integer encodings, checksums, internal key layout) and
//! the [`fs::FileSystem`] abstraction that all I/O goes through. Keeping I/O
//! behind a trait is what lets the test suite run the real engine on top of
//! [`fs::MemFs`], an in-memory file system that can simulate a power loss.

pub mod checksum;
pub mod coding;
pub mod error;
pub mod fs;
pub mod iter;
pub mod key;

pub use error::{Error, Result};
pub use key::{InternalKey, SeqNo, ValueKind};
