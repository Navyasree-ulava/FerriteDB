//! Names of the files in a database directory.
//!
//! | Name               | Contents                                   |
//! |--------------------|--------------------------------------------|
//! | `000042.log`       | write-ahead log segment                     |
//! | `000043.sst`       | sorted string table                         |
//! | `000045.blob`      | large values stored outside the tables      |
//! | `MANIFEST-000007`  | log of version edits                        |
//! | `CURRENT`          | name of the live MANIFEST, plus a newline   |
//! | `LOCK`             | held while a process has the database open  |
//! | `000044.tmp`       | file being written, renamed when complete   |
//!
//! All numbered files share one counter, so a number identifies a file
//! uniquely for the database's lifetime. That is what lets the block cache
//! key on file number without ever confusing two files.

/// Name of the file pointing at the live MANIFEST.
pub const CURRENT: &str = "CURRENT";
/// Name of the lock file.
pub const LOCK: &str = "LOCK";

/// A recognized database file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FileKind {
    /// Write-ahead log segment.
    Wal(u64),
    /// Sorted string table.
    Table(u64),
    /// Blob file holding values stored outside the tables.
    Blob(u64),
    /// Manifest log.
    Manifest(u64),
    /// The `CURRENT` pointer.
    Current,
    /// The `LOCK` file.
    Lock,
    /// A temporary file that should be deleted on recovery.
    Temp(u64),
}

impl FileKind {
    /// The file name for this kind.
    pub fn file_name(self) -> String {
        match self {
            FileKind::Wal(n) => format!("{n:06}.log"),
            FileKind::Table(n) => format!("{n:06}.sst"),
            FileKind::Blob(n) => format!("{n:06}.blob"),
            FileKind::Manifest(n) => format!("MANIFEST-{n:06}"),
            FileKind::Current => CURRENT.to_owned(),
            FileKind::Lock => LOCK.to_owned(),
            FileKind::Temp(n) => format!("{n:06}.tmp"),
        }
    }

    /// Recognizes a file name, or returns `None` for files FerriteDB did not
    /// create (which recovery must leave alone).
    pub fn parse(name: &str) -> Option<FileKind> {
        match name {
            CURRENT => return Some(FileKind::Current),
            LOCK => return Some(FileKind::Lock),
            _ => {}
        }
        if let Some(n) = name.strip_prefix("MANIFEST-") {
            return parse_number(n).map(FileKind::Manifest);
        }
        let (stem, ext) = name.rsplit_once('.')?;
        let n = parse_number(stem)?;
        match ext {
            "log" => Some(FileKind::Wal(n)),
            "sst" => Some(FileKind::Table(n)),
            "blob" => Some(FileKind::Blob(n)),
            "tmp" => Some(FileKind::Temp(n)),
            _ => None,
        }
    }
}

/// Strict decimal parse: digits only (no sign, no whitespace).
fn parse_number(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        for kind in [
            FileKind::Wal(1),
            FileKind::Table(42),
            FileKind::Blob(123),
            FileKind::Manifest(7),
            FileKind::Current,
            FileKind::Lock,
            FileKind::Temp(9),
            FileKind::Table(12_345_678), // wider than the zero padding
        ] {
            assert_eq!(FileKind::parse(&kind.file_name()), Some(kind), "{kind:?}");
        }
        assert_eq!(FileKind::Wal(42).file_name(), "000042.log");
    }

    #[test]
    fn rejects_foreign_files() {
        for name in [
            "",
            "README",
            "foo.sst",
            "+12.log",
            " 12.log",
            "12.LOG",
            "MANIFEST-",
            "MANIFEST-x",
            "000001.sst.bak",
            "99999999999999999999999.sst",
        ] {
            assert_eq!(FileKind::parse(name), None, "{name:?}");
        }
    }
}
