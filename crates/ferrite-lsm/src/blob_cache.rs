//! Keeps recently used blob files open, and reads values through them.
//!
//! Like [`crate::table_cache`], at most `capacity` files stay open and the
//! least recently used one is closed to make room. Values themselves are not
//! cached (the OS page cache serves them).
//!
//! The caller is responsible for the file still existing: it reads only
//! through a pointer from a table of a version it holds, and a version keeps
//! every blob file its tables reference out of obsolete-file cleanup (see
//! "Guards and file deletion" in `crate::super_version`).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use ferrite_core::fs::{FileSystem, RandomAccessFile};
use ferrite_core::{Error, Result};

use crate::blob_file::{self, BlobPointer};
use crate::filename::FileKind;
use crate::version_set::Version;

#[derive(Debug)]
pub(crate) struct BlobCache {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    capacity: usize,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// File number to open file and the tick of its last use.
    files: HashMap<u64, (Arc<dyn RandomAccessFile>, u64)>,
    tick: u64,
}

impl State {
    fn touch(&mut self, number: u64) -> Option<Arc<dyn RandomAccessFile>> {
        self.tick += 1;
        let (file, used) = self.files.get_mut(&number)?;
        *used = self.tick;
        Some(Arc::clone(file))
    }
}

impl BlobCache {
    pub(crate) fn new(fs: Arc<dyn FileSystem>, dir: PathBuf, capacity: usize) -> Self {
        BlobCache {
            fs,
            dir,
            capacity: capacity.max(1),
            state: Mutex::default(),
        }
    }

    /// Reads the value of `user_key` that the encoded pointer `pointer` leads
    /// to. `version` must be the version whose table held the pointer; it
    /// says how large the blob file was when it was written.
    pub(crate) fn read(
        &self,
        version: &Version,
        pointer: &[u8],
        user_key: &[u8],
    ) -> Result<Vec<u8>> {
        let pointer = BlobPointer::decode(pointer)?;
        let blob = version
            .blob_files
            .get(&pointer.file_number)
            .ok_or_else(|| {
                Error::corruption(format!(
                    "value pointer names blob file {}, which is not live",
                    pointer.file_number
                ))
            })?;
        self.read_pointer(&pointer, blob.meta.file_size, user_key)
    }

    /// Like [`BlobCache::read`], for a decoded pointer into a blob file whose
    /// recorded size is `file_size`. The caller must hold a version that
    /// lists the file.
    pub(crate) fn read_pointer(
        &self,
        pointer: &BlobPointer,
        file_size: u64,
        user_key: &[u8],
    ) -> Result<Vec<u8>> {
        let file = self.open(pointer.file_number, file_size)?;
        blob_file::read_value(file.as_ref(), file_size, pointer, user_key)
    }

    /// Returns the open file `number`, opening and checking it if necessary.
    fn open(&self, number: u64, file_size: u64) -> Result<Arc<dyn RandomAccessFile>> {
        if let Some(f) = self.lock().touch(number) {
            return Ok(f);
        }
        // Open outside the lock; a racing opener just wastes one open.
        let path = self.dir.join(FileKind::Blob(number).file_name());
        let file = self.fs.open_random_access(&path)?;
        // Catches a truncated or replaced file before any record is trusted.
        blob_file::read_properties(file.as_ref(), file_size)?;
        let mut state = self.lock();
        if let Some(f) = state.touch(number) {
            return Ok(f);
        }
        while state.files.len() >= self.capacity {
            let oldest = state.files.iter().min_by_key(|(_, (_, used))| *used);
            let Some(&oldest) = oldest.map(|(n, _)| n) else {
                break;
            };
            state.files.remove(&oldest);
        }
        let tick = state.tick;
        state.files.insert(number, (Arc::clone(&file), tick));
        Ok(file)
    }

    /// Closes a blob file that is about to be deleted.
    pub(crate) fn evict(&self, number: u64) {
        self.lock().files.remove(&number);
    }

    /// File numbers of the open blob files.
    #[cfg(test)]
    pub(crate) fn cached(&self) -> Vec<u64> {
        let mut numbers: Vec<u64> = self.lock().files.keys().copied().collect();
        numbers.sort_unstable();
        numbers
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}
