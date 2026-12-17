//! The error type used across the engine.

use std::fmt;
use std::io;
use std::sync::Arc;

/// Convenience alias used throughout FerriteDB.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors produced by the storage engine.
///
/// `Clone` so iterators can keep reporting an error they hit; the I/O
/// error is shared behind an `Arc` for that reason.
///
/// Corruption is kept distinct from I/O failure on purpose: an I/O error may
/// be transient (disk full, permission denied), while corruption means bytes on
/// disk failed validation and recovery policy has to decide what to do.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error {
    /// An operating-system level I/O failure.
    Io(Arc<io::Error>),
    /// Persistent data failed a checksum or structural check.
    Corruption(String),
    /// The caller passed an argument the engine cannot accept.
    InvalidArgument(String),
    /// The database has been closed or a background error made it read-only.
    Closed,
    /// Another process (or handle) holds the database lock.
    Locked(String),
    /// A transaction was not committed: a key it wrote or read for update
    /// was written by someone else after its snapshot. Nothing of it was
    /// written; retrying from a new snapshot may succeed.
    Conflict,
    /// The database uses a format feature this build does not support,
    /// such as one written by a newer version.
    Unsupported(String),
}

impl Error {
    /// Builds an [`Error::Corruption`] from anything printable.
    pub fn corruption(msg: impl Into<String>) -> Self {
        Error::Corruption(msg.into())
    }

    /// Builds an [`Error::InvalidArgument`] from anything printable.
    pub fn invalid_argument(msg: impl Into<String>) -> Self {
        Error::InvalidArgument(msg.into())
    }

    /// The underlying I/O error kind, if this is an I/O error.
    pub fn io_kind(&self) -> Option<io::ErrorKind> {
        match self {
            Error::Io(e) => Some(e.kind()),
            _ => None,
        }
    }

    /// Builds an [`Error::Unsupported`] from anything printable.
    pub fn unsupported(msg: impl Into<String>) -> Self {
        Error::Unsupported(msg.into())
    }

    /// Returns `true` if this error indicates on-disk corruption.
    pub fn is_corruption(&self) -> bool {
        matches!(self, Error::Corruption(_))
    }

    /// Returns `true` if this is a transaction conflict ([`Error::Conflict`]).
    pub fn is_conflict(&self) -> bool {
        matches!(self, Error::Conflict)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Corruption(msg) => write!(f, "corruption: {msg}"),
            Error::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Error::Closed => f.write_str("database is closed"),
            Error::Locked(what) => write!(f, "{what} is locked by another user"),
            Error::Conflict => f.write_str(
                "transaction conflict: a key it wrote or read for update changed after its snapshot",
            ),
            Error::Unsupported(msg) => write!(f, "unsupported: {msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(Arc::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_and_source() {
        let e = Error::from(io::Error::other("boom"));
        assert!(e.to_string().contains("boom"));
        assert!(std::error::Error::source(&e).is_some());

        let c = Error::corruption("bad block");
        assert!(c.is_corruption());
        assert_eq!(c.to_string(), "corruption: bad block");
        assert!(std::error::Error::source(&c).is_none());

        assert!(Error::Conflict.is_conflict());
        assert!(!c.is_conflict());
        assert!(Error::Conflict.to_string().contains("conflict"));

        let u = Error::unsupported("feature bits 0x2");
        assert_eq!(u.to_string(), "unsupported: feature bits 0x2");
        assert!(!u.is_corruption());
    }
}
