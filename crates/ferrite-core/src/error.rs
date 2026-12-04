//! The error type used across the engine.

use std::fmt;
use std::io;

/// Convenience alias used throughout FerriteDB.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors produced by the storage engine.
///
/// Corruption is kept distinct from I/O failure on purpose: an I/O error may
/// be transient (disk full, permission denied), while corruption means bytes on
/// disk failed validation and recovery policy has to decide what to do.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// An operating-system level I/O failure.
    Io(io::Error),
    /// Persistent data failed a checksum or structural check.
    Corruption(String),
    /// The caller passed an argument the engine cannot accept.
    InvalidArgument(String),
    /// The database has been closed or a background error made it read-only.
    Closed,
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

    /// Returns `true` if this error indicates on-disk corruption.
    pub fn is_corruption(&self) -> bool {
        matches!(self, Error::Corruption(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Corruption(msg) => write!(f, "corruption: {msg}"),
            Error::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Error::Closed => f.write_str("database is closed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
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
    }
}
