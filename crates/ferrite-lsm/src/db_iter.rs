//! User-facing range scans over a snapshot.

use std::ops::Bound;
use std::sync::Arc;

use ferrite_core::iter::InternalIterator;
use ferrite_core::key::ParsedInternalKey;
use ferrite_core::{Error, Result, SeqNo, ValueKind};

use crate::blob_cache::BlobCache;
use crate::merge::MergingIterator;
use crate::super_version::SuperVersion;

/// Iterator over `(key, value)` pairs in key order, as of the moment the
/// scan started. Hides older versions, tombstones and newer writes.
#[derive(Debug)]
pub struct DbIterator {
    inner: MergingIterator,
    snapshot: SeqNo,
    end: Bound<Vec<u8>>,
    /// User key whose newest visible version was already handled.
    last_user_key: Option<Vec<u8>>,
    done: bool,
    /// Keeps the memtables and version of the scan alive, and with the
    /// version the blob files its tables reference.
    sv: Arc<SuperVersion>,
    blobs: Arc<BlobCache>,
}

impl DbIterator {
    pub(crate) fn new(
        mut inner: MergingIterator,
        sv: Arc<SuperVersion>,
        blobs: Arc<BlobCache>,
        snapshot: SeqNo,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
    ) -> Self {
        let mut last_user_key = None;
        match &start {
            Bound::Unbounded => inner.seek_to_first(),
            Bound::Included(k) | Bound::Excluded(k) => {
                let target = ferrite_core::InternalKey::for_lookup(k, snapshot);
                inner.seek(target.as_bytes());
                if matches!(start, Bound::Excluded(_)) {
                    last_user_key = Some(k.clone());
                }
            }
        }
        DbIterator {
            inner,
            snapshot,
            end,
            last_user_key,
            done: false,
            sv,
            blobs,
        }
    }

    fn past_end(&self, user_key: &[u8]) -> bool {
        match &self.end {
            Bound::Unbounded => false,
            Bound::Included(e) => user_key > e.as_slice(),
            Bound::Excluded(e) => user_key >= e.as_slice(),
        }
    }
}

impl Iterator for DbIterator {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.done {
            if !self.inner.valid() {
                self.done = true;
                return self.inner.status().err().map(Err);
            }
            let Some(parsed) = ParsedInternalKey::parse(self.inner.key()) else {
                self.done = true;
                return Some(Err(Error::corruption("malformed internal key during scan")));
            };
            if parsed.seqno > self.snapshot {
                self.inner.next();
                continue;
            }
            if self.past_end(parsed.user_key) {
                self.done = true;
                return None;
            }
            if self.last_user_key.as_deref() == Some(parsed.user_key) {
                self.inner.next(); // an older version of a key already decided
                continue;
            }
            self.last_user_key = Some(parsed.user_key.to_vec());
            // A blob value is read only for an entry the scan returns, never
            // for the older versions and tombstones it skips.
            let item = match parsed.kind {
                ValueKind::Put => Some((parsed.user_key.to_vec(), self.inner.value().to_vec())),
                ValueKind::Delete => None,
                ValueKind::BlobIndex => {
                    let value =
                        self.blobs
                            .read(&self.sv.version, self.inner.value(), parsed.user_key);
                    match value {
                        Ok(value) => Some((parsed.user_key.to_vec(), value)),
                        Err(e) => {
                            self.done = true;
                            return Some(Err(e));
                        }
                    }
                }
            };
            self.inner.next();
            if let Some(item) = item {
                return Some(Ok(item));
            }
        }
        None
    }
}
