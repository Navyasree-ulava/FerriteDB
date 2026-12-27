//! File-system abstraction.
//!
//! All engine I/O goes through [`FileSystem`]. Two implementations ship here:
//!
//! * [`StdFs`] uses the real operating-system file system.
//! * [`MemFs`] is an in-memory file system with an explicit durability model,
//!   used to test crash recovery deterministically.
//!
//! # Durability contract
//!
//! The engine may only assume data survives a crash if:
//!
//! 1. the file contents were made durable with [`WritableFile::sync`], **and**
//! 2. the directory entry (from creating or renaming the file) was made
//!    durable with [`FileSystem::sync_dir`] on the parent directory.
//!
//! [`MemFs::crash`] enforces exactly this (it is stricter than most real file
//! systems, which is the point). Files are never overwritten in place: the
//! engine always writes a new file and renames it into position.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::{Error, Result};

/// A file opened for appending, such as a WAL segment or an SSTable under construction.
pub trait WritableFile: Send + fmt::Debug {
    /// Appends `data` at the end of the file (may be buffered).
    fn append(&mut self, data: &[u8]) -> Result<()>;
    /// Pushes buffered data to the operating system. Not durable on its own.
    fn flush(&mut self) -> Result<()>;
    /// Flushes and makes the file contents durable (`fdatasync`).
    fn sync(&mut self) -> Result<()>;
}

/// A file read front to back, used for WAL and manifest replay.
pub trait SequentialFile: Send + fmt::Debug {
    /// Reads up to `buf.len()` bytes; returns 0 at end of file.
    fn read(&mut self, buf: &mut [u8]) -> Result<usize>;
}

/// An immutable file read at arbitrary offsets, such as an SSTable.
///
/// Implementations must allow concurrent reads from many threads.
pub trait RandomAccessFile: Send + Sync + fmt::Debug {
    /// Fills `buf` with the bytes starting at `offset`, failing on short read.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()>;
    /// File length when it was opened.
    fn size(&self) -> u64;
}

/// The operations the engine needs from a file system.
pub trait FileSystem: Send + Sync + fmt::Debug {
    /// Creates `path` and all missing parents.
    fn create_dir_all(&self, path: &Path) -> Result<()>;
    /// Creates a new, empty file for writing, replacing any existing entry.
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>>;
    /// Opens a file for sequential reading.
    fn open_sequential(&self, path: &Path) -> Result<Box<dyn SequentialFile>>;
    /// Opens a file for positional reads.
    fn open_random_access(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>>;
    /// Whether a file or directory exists at `path`.
    fn exists(&self, path: &Path) -> bool;
    /// Current length of the file at `path`.
    fn file_size(&self, path: &Path) -> Result<u64>;
    /// Names (not full paths) of the files in directory `path`, sorted.
    fn list_dir(&self, path: &Path) -> Result<Vec<String>>;
    /// Atomically renames `from` to `to`, replacing `to` if it exists.
    fn rename(&self, from: &Path, to: &Path) -> Result<()>;
    /// Removes a file.
    fn remove_file(&self, path: &Path) -> Result<()>;
    /// Makes directory entries in `path` (creates, renames, removes) durable.
    fn sync_dir(&self, path: &Path) -> Result<()>;
    /// Takes an exclusive lock on `path` (creating the file if needed), held
    /// until the returned guard is dropped. Fails with [`Error::Locked`] if
    /// someone else holds it.
    fn lock_file(&self, path: &Path) -> Result<FileLock>;
}

/// An exclusive lock held until dropped. See [`FileSystem::lock_file`].
pub struct FileLock {
    _guard: Box<dyn Send + Sync>,
}

impl FileLock {
    fn new(guard: impl Send + Sync + 'static) -> Self {
        FileLock {
            _guard: Box::new(guard),
        }
    }
}

impl fmt::Debug for FileLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FileLock")
    }
}

// ---------------------------------------------------------------------------
// StdFs
// ---------------------------------------------------------------------------

/// The real file system.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdFs;

const WRITE_BUFFER: usize = 64 * 1024;

#[derive(Debug)]
struct StdWritableFile {
    inner: BufWriter<File>,
}

impl WritableFile for StdWritableFile {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        Ok(self.inner.write_all(data)?)
    }

    fn flush(&mut self) -> Result<()> {
        Ok(self.inner.flush()?)
    }

    fn sync(&mut self) -> Result<()> {
        self.inner.flush()?;
        Ok(self.inner.get_ref().sync_data()?)
    }
}

#[derive(Debug)]
struct StdSequentialFile {
    file: File,
}

impl SequentialFile for StdSequentialFile {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        Ok(self.file.read(buf)?)
    }
}

#[derive(Debug)]
struct StdRandomAccessFile {
    file: File,
    size: u64,
}

impl RandomAccessFile for StdRandomAccessFile {
    #[cfg(unix)]
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        use std::os::unix::fs::FileExt;
        Ok(self.file.read_exact_at(buf, offset)?)
    }

    #[cfg(windows)]
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> Result<()> {
        // `seek_read` uses an OVERLAPPED offset, so concurrent calls on the
        // same handle are safe; it does move the cursor, which we never use.
        use std::os::windows::fs::FileExt;
        while !buf.is_empty() {
            match self.file.seek_read(buf, offset) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        self.size
    }
}

impl FileSystem for StdFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        Ok(fs::create_dir_all(path)?)
    }

    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(Box::new(StdWritableFile {
            inner: BufWriter::with_capacity(WRITE_BUFFER, file),
        }))
    }

    fn open_sequential(&self, path: &Path) -> Result<Box<dyn SequentialFile>> {
        Ok(Box::new(StdSequentialFile {
            file: File::open(path)?,
        }))
    }

    fn open_random_access(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>> {
        let file = File::open(path)?;
        let size = file.metadata()?.len();
        Ok(Arc::new(StdRandomAccessFile { file, size }))
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }

    fn file_size(&self, path: &Path) -> Result<u64> {
        Ok(fs::metadata(path)?.len())
    }

    fn list_dir(&self, path: &Path) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        names.sort();
        Ok(names)
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        Ok(fs::rename(from, to)?)
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        Ok(fs::remove_file(path)?)
    }

    #[cfg(unix)]
    fn sync_dir(&self, path: &Path) -> Result<()> {
        // `Path::parent` of a bare relative name is empty, meaning ".".
        let path = if path.as_os_str().is_empty() {
            Path::new(".")
        } else {
            path
        };
        Ok(File::open(path)?.sync_all()?)
    }

    #[cfg(not(unix))]
    fn sync_dir(&self, _path: &Path) -> Result<()> {
        // NTFS journals metadata and Windows cannot open a directory handle
        // without extra flags; directory fsync is not available there.
        Ok(())
    }

    fn lock_file(&self, path: &Path) -> Result<FileLock> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            // The OS releases the lock when the file handle is closed.
            Ok(()) => Ok(FileLock::new(file)),
            Err(fs::TryLockError::WouldBlock) => Err(Error::Locked(path.display().to_string())),
            Err(fs::TryLockError::Error(e)) => Err(e.into()),
        }
    }
}

// ---------------------------------------------------------------------------
// MemFs
// ---------------------------------------------------------------------------

/// How [`MemFs::crash`] treats data that was written but never synced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashMode {
    /// Every unsynced byte is lost.
    DropUnsynced,
    /// A pseudo-random prefix of each file's unsynced tail survives, modelling
    /// torn writes. The seed makes the outcome reproducible.
    TornTail {
        /// Seed for the deterministic prefix-length generator.
        seed: u64,
    },
}

/// What an injected fault does to the operation it hits. See [`MemFs::inject`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    /// The operation fails and changes nothing.
    Io,
    /// The disk is full. An append writes nothing.
    NoSpace,
    /// An append writes the first half of its data and then fails; any other
    /// operation fails and changes nothing.
    ShortWrite,
}

/// A failure for [`MemFs`] to produce.
///
/// The operations counted are the ones that change the file system: creating,
/// appending to, syncing, renaming and removing files, and `sync_dir`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fault {
    /// Number of operations that succeed before the first failure.
    pub after: u64,
    /// How the operation fails.
    pub kind: FaultKind,
    /// Whether every later operation fails too, or only the one.
    pub persistent: bool,
}

type InodeId = u64;

#[derive(Debug, Default)]
struct Inode {
    data: Vec<u8>,
    synced_len: usize,
}

#[derive(Debug, Default)]
struct Dir {
    /// Entries as the running process sees them.
    live: BTreeMap<String, InodeId>,
    /// Entries as of the last `sync_dir`; what survives a crash.
    durable: BTreeMap<String, InodeId>,
}

#[derive(Debug, Default)]
struct MemState {
    inodes: HashMap<InodeId, Inode>,
    dirs: BTreeMap<PathBuf, Dir>,
    next_inode: InodeId,
    /// Bumped on every crash; handles from an older generation stop working.
    generation: u64,
    /// Paths currently locked via `lock_file`.
    locks: HashSet<PathBuf>,
    /// The fault to produce, if any.
    fault: Option<Fault>,
    /// Changing operations attempted since the last `inject`.
    operations: u64,
}

impl MemState {
    /// Counts one changing operation and says how it is to fail, if at all.
    fn next_fault(&mut self) -> Option<FaultKind> {
        let n = self.operations;
        self.operations += 1;
        let fault = self.fault?;
        let hit = n == fault.after || (fault.persistent && n > fault.after);
        hit.then_some(fault.kind)
    }

    fn admit(&mut self) -> Result<()> {
        self.next_fault().map_or(Ok(()), |kind| Err(injected(kind)))
    }

    fn split(path: &Path) -> Result<(PathBuf, String)> {
        let name = path
            .file_name()
            .ok_or_else(|| Error::invalid_argument(format!("no file name in {}", path.display())))?
            .to_string_lossy()
            .into_owned();
        let parent = path.parent().map(Path::to_path_buf).unwrap_or_default();
        Ok((parent, name))
    }

    fn dir_mut(&mut self, dir: &Path) -> Result<&mut Dir> {
        self.dirs.get_mut(dir).ok_or_else(|| not_found(dir))
    }

    fn lookup(&self, path: &Path) -> Result<InodeId> {
        let (parent, name) = Self::split(path)?;
        self.dirs
            .get(&parent)
            .and_then(|d| d.live.get(&name))
            .copied()
            .ok_or_else(|| not_found(path))
    }

    fn inode(&self, id: InodeId) -> &Inode {
        self.inodes
            .get(&id)
            .expect("MemFs invariant: referenced inode exists")
    }

    fn inode_mut(&mut self, id: InodeId) -> &mut Inode {
        self.inodes
            .get_mut(&id)
            .expect("MemFs invariant: referenced inode exists")
    }

    /// Drops inodes no directory entry (live or durable) refers to and no
    /// open handle needs. Open handles keep working on unlinked files, as on
    /// POSIX, so this only runs on crash when all handles are invalidated.
    fn collect_garbage(&mut self) {
        let referenced: std::collections::HashSet<InodeId> = self
            .dirs
            .values()
            .flat_map(|d| d.live.values().chain(d.durable.values()))
            .copied()
            .collect();
        self.inodes.retain(|id, _| referenced.contains(id));
    }
}

fn not_found(path: &Path) -> Error {
    io::Error::new(io::ErrorKind::NotFound, path.display().to_string()).into()
}

fn injected(kind: FaultKind) -> Error {
    match kind {
        FaultKind::NoSpace => {
            io::Error::new(io::ErrorKind::StorageFull, "injected disk full").into()
        }
        FaultKind::Io => io::Error::other("injected I/O error").into(),
        FaultKind::ShortWrite => {
            io::Error::new(io::ErrorKind::WriteZero, "injected short write").into()
        }
    }
}

fn stale_handle() -> Error {
    io::Error::other("file handle invalidated by simulated crash").into()
}

/// An in-memory file system with a strict crash model. Cloning shares state.
#[derive(Debug, Clone, Default)]
pub struct MemFs {
    state: Arc<Mutex<MemState>>,
}

impl MemFs {
    /// Creates an empty file system.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, MemState> {
        // A panic while holding the lock cannot leave MemState half-updated in
        // a way that matters for tests, so ignore poisoning.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Makes operations fail as `fault` says, counting from now. `None`
    /// repairs the file system. Either way the count restarts at zero.
    pub fn inject(&self, fault: Option<Fault>) {
        let mut st = self.lock();
        st.fault = fault;
        st.operations = 0;
    }

    /// Changing operations attempted since the last [`inject`](Self::inject),
    /// or since creation. Failed ones count.
    pub fn operations(&self) -> u64 {
        self.lock().operations
    }

    /// Simulates a power failure: unsynced data and directory changes that
    /// were never `sync_dir`'d are discarded, and every open handle becomes
    /// invalid. Directories themselves are assumed to survive.
    pub fn crash(&self, mode: CrashMode) {
        let mut st = self.lock();
        st.generation += 1;
        st.locks.clear(); // the crashed process no longer holds anything
        for dir in st.dirs.values_mut() {
            dir.live = dir.durable.clone();
        }
        st.collect_garbage();
        let mut rng = match mode {
            CrashMode::DropUnsynced => None,
            CrashMode::TornTail { seed } => Some(SplitMix64(seed)),
        };
        // Sort inode ids so TornTail is reproducible regardless of HashMap order.
        let mut ids: Vec<InodeId> = st.inodes.keys().copied().collect();
        ids.sort_unstable();
        for id in ids {
            let inode = st.inode_mut(id);
            let unsynced = inode.data.len() - inode.synced_len;
            let keep = match rng.as_mut() {
                Some(r) if unsynced > 0 => (r.next() % (unsynced as u64 + 1)) as usize,
                _ => 0,
            };
            let new_len = inode.synced_len + keep;
            inode.data.truncate(new_len);
            inode.synced_len = new_len;
        }
    }
}

/// Tiny deterministic PRNG so `ferrite-core` needs no `rand` dependency.
#[derive(Debug)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

#[derive(Debug)]
struct MemHandle {
    fs: MemFs,
    inode: InodeId,
    generation: u64,
}

impl MemHandle {
    fn with<T>(&self, f: impl FnOnce(&mut MemState) -> T) -> Result<T> {
        let mut st = self.fs.lock();
        if st.generation != self.generation {
            return Err(stale_handle());
        }
        Ok(f(&mut st))
    }
}

#[derive(Debug)]
struct MemWritableFile(MemHandle);

impl WritableFile for MemWritableFile {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        let id = self.0.inode;
        self.0.with(|st| {
            let fault = st.next_fault();
            let len = match fault {
                None => data.len(),
                Some(FaultKind::ShortWrite) => data.len() / 2,
                Some(_) => 0,
            };
            st.inode_mut(id).data.extend_from_slice(&data[..len]);
            fault.map_or(Ok(()), |kind| Err(injected(kind)))
        })?
    }

    fn flush(&mut self) -> Result<()> {
        self.0.with(|_| ())
    }

    fn sync(&mut self) -> Result<()> {
        let id = self.0.inode;
        self.0.with(|st| {
            st.admit()?;
            let inode = st.inode_mut(id);
            inode.synced_len = inode.data.len();
            Ok(())
        })?
    }
}

#[derive(Debug)]
struct MemSequentialFile {
    handle: MemHandle,
    pos: usize,
}

impl SequentialFile for MemSequentialFile {
    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        let (id, pos) = (self.handle.inode, self.pos);
        let n = self.handle.with(|st| {
            let data = &st.inode(id).data;
            let n = buf.len().min(data.len().saturating_sub(pos));
            buf[..n].copy_from_slice(&data[pos..pos + n]);
            n
        })?;
        self.pos += n;
        Ok(n)
    }
}

#[derive(Debug)]
struct MemRandomAccessFile {
    handle: MemHandle,
    size: u64,
}

impl RandomAccessFile for MemRandomAccessFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let id = self.handle.inode;
        self.handle.with(|st| {
            let data = &st.inode(id).data;
            let start = usize::try_from(offset).ok().filter(|&s| s <= data.len());
            match start.and_then(|s| data.get(s..s.checked_add(buf.len())?)) {
                Some(src) => {
                    buf.copy_from_slice(src);
                    Ok(())
                }
                None => Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
            }
        })?
    }

    fn size(&self) -> u64 {
        self.size
    }
}

impl FileSystem for MemFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        let mut st = self.lock();
        for ancestor in path.ancestors() {
            st.dirs.entry(ancestor.to_path_buf()).or_default();
        }
        Ok(())
    }

    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        let mut st = self.lock();
        let (parent, name) = MemState::split(path)?;
        let id = st.next_inode;
        st.admit()?;
        st.dir_mut(&parent)?.live.insert(name, id);
        st.next_inode += 1;
        st.inodes.insert(id, Inode::default());
        let generation = st.generation;
        Ok(Box::new(MemWritableFile(MemHandle {
            fs: self.clone(),
            inode: id,
            generation,
        })))
    }

    fn open_sequential(&self, path: &Path) -> Result<Box<dyn SequentialFile>> {
        let st = self.lock();
        let inode = st.lookup(path)?;
        let handle = MemHandle {
            fs: self.clone(),
            inode,
            generation: st.generation,
        };
        Ok(Box::new(MemSequentialFile { handle, pos: 0 }))
    }

    fn open_random_access(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>> {
        let st = self.lock();
        let inode = st.lookup(path)?;
        let size = st.inode(inode).data.len() as u64;
        let handle = MemHandle {
            fs: self.clone(),
            inode,
            generation: st.generation,
        };
        Ok(Arc::new(MemRandomAccessFile { handle, size }))
    }

    fn exists(&self, path: &Path) -> bool {
        let st = self.lock();
        st.dirs.contains_key(path) || st.lookup(path).is_ok()
    }

    fn file_size(&self, path: &Path) -> Result<u64> {
        let st = self.lock();
        let id = st.lookup(path)?;
        Ok(st.inode(id).data.len() as u64)
    }

    fn list_dir(&self, path: &Path) -> Result<Vec<String>> {
        let st = self.lock();
        let dir = st.dirs.get(path).ok_or_else(|| not_found(path))?;
        Ok(dir.live.keys().cloned().collect()) // BTreeMap keys are sorted
    }

    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        let mut st = self.lock();
        let (from_dir, from_name) = MemState::split(from)?;
        let (to_dir, to_name) = MemState::split(to)?;
        st.dir_mut(&to_dir)?; // validate the target directory before mutating
        st.admit()?;
        let id = st
            .dir_mut(&from_dir)?
            .live
            .remove(&from_name)
            .ok_or_else(|| not_found(from))?;
        st.dir_mut(&to_dir)?.live.insert(to_name, id);
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> Result<()> {
        let mut st = self.lock();
        let (parent, name) = MemState::split(path)?;
        st.admit()?;
        st.dir_mut(&parent)?
            .live
            .remove(&name)
            .map(|_| ())
            .ok_or_else(|| not_found(path))
    }

    fn sync_dir(&self, path: &Path) -> Result<()> {
        let mut st = self.lock();
        st.admit()?;
        let dir = st.dir_mut(path)?;
        dir.durable = dir.live.clone();
        Ok(())
    }

    fn lock_file(&self, path: &Path) -> Result<FileLock> {
        let mut st = self.lock();
        let (parent, _) = MemState::split(path)?;
        st.dir_mut(&parent)?;
        if !st.locks.insert(path.to_path_buf()) {
            return Err(Error::Locked(path.display().to_string()));
        }
        let generation = st.generation;
        Ok(FileLock::new(MemLockGuard {
            fs: self.clone(),
            path: path.to_path_buf(),
            generation,
        }))
    }
}

struct MemLockGuard {
    fs: MemFs,
    path: PathBuf,
    generation: u64,
}

impl Drop for MemLockGuard {
    fn drop(&mut self) {
        let mut st = self.fs.lock();
        // After a simulated crash the lock was already released, and a new
        // owner may hold it; only release a lock we still own.
        if st.generation == self.generation {
            st.locks.remove(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_all(fs: &dyn FileSystem, path: &Path) -> Vec<u8> {
        let mut f = fs.open_sequential(path).unwrap();
        let mut out = Vec::new();
        let mut buf = [0u8; 3]; // small buffer exercises partial reads
        loop {
            let n = f.read(&mut buf).unwrap();
            if n == 0 {
                return out;
            }
            out.extend_from_slice(&buf[..n]);
        }
    }

    /// Behaviour every implementation must share.
    fn exercise(fs: &dyn FileSystem, root: &Path) {
        fs.create_dir_all(root).unwrap();
        let a = root.join("a.log");
        let mut w = fs.create(&a).unwrap();
        w.append(b"hello ").unwrap();
        w.append(b"world").unwrap();
        w.sync().unwrap();
        drop(w);

        assert!(fs.exists(&a));
        assert_eq!(fs.file_size(&a).unwrap(), 11);
        assert_eq!(read_all(fs, &a), b"hello world");

        let r = fs.open_random_access(&a).unwrap();
        assert_eq!(r.size(), 11);
        let mut buf = [0u8; 5];
        r.read_exact_at(&mut buf, 6).unwrap();
        assert_eq!(&buf, b"world");
        assert!(
            r.read_exact_at(&mut buf, 8).is_err(),
            "short read must fail"
        );

        let b = root.join("b.log");
        fs.rename(&a, &b).unwrap();
        assert!(!fs.exists(&a));
        assert_eq!(fs.list_dir(root).unwrap(), vec!["b.log".to_string()]);
        fs.sync_dir(root).unwrap();

        fs.remove_file(&b).unwrap();
        assert!(fs.list_dir(root).unwrap().is_empty());
        assert!(fs.remove_file(&b).is_err());
        assert!(fs.open_sequential(&b).is_err());

        let lock_path = root.join("LOCK");
        let guard = fs.lock_file(&lock_path).unwrap();
        assert!(matches!(fs.lock_file(&lock_path), Err(Error::Locked(_))));
        drop(guard);
        drop(fs.lock_file(&lock_path).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "real file I/O; Miri's Windows shim lacks append mode")]
    fn std_fs_contract() {
        let dir = std::env::temp_dir().join(format!("ferrite-core-fs-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        exercise(&StdFs, &dir);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn mem_fs_contract() {
        exercise(&MemFs::new(), Path::new("/db"));
    }

    #[test]
    fn injected_faults_hit_the_chosen_operation() {
        let fs = MemFs::new();
        let root = Path::new("/db");
        fs.create_dir_all(root).unwrap();
        let path = root.join("f");
        fs.inject(Some(Fault {
            after: 2,
            kind: FaultKind::ShortWrite,
            persistent: false,
        }));
        let mut w = fs.create(&path).unwrap();
        w.append(b"ab").unwrap();
        assert!(w.append(b"cdef").is_err(), "the third operation fails");
        w.append(b"g").unwrap();
        assert_eq!(read_all(&fs, &path), b"abcdg");
        assert_eq!(fs.operations(), 4);

        fs.inject(Some(Fault {
            after: 0,
            kind: FaultKind::NoSpace,
            persistent: true,
        }));
        assert!(w.append(b"h").is_err());
        assert!(w.sync().is_err());
        assert!(fs.sync_dir(root).is_err());
        assert!(fs.create(&root.join("g")).is_err());
        assert!(fs.rename(&path, &root.join("g")).is_err());
        assert!(fs.remove_file(&path).is_err());
        assert_eq!(read_all(&fs, &path), b"abcdg", "nothing changed");

        fs.inject(None);
        w.sync().unwrap();
    }

    #[test]
    fn crash_drops_unsynced_data_and_entries() {
        let fs = MemFs::new();
        let root = Path::new("/db");
        fs.create_dir_all(root).unwrap();

        // Durable file: synced contents + synced directory entry.
        let mut w = fs.create(&root.join("durable")).unwrap();
        w.append(b"keep").unwrap();
        w.sync().unwrap();
        w.append(b"-lost").unwrap(); // never synced
        fs.sync_dir(root).unwrap();

        // Contents synced, but the directory entry never was.
        let mut w2 = fs.create(&root.join("orphan")).unwrap();
        w2.append(b"x").unwrap();
        w2.sync().unwrap();

        fs.crash(CrashMode::DropUnsynced);

        assert_eq!(fs.list_dir(root).unwrap(), vec!["durable".to_string()]);
        assert_eq!(read_all(&fs, &root.join("durable")), b"keep");
        assert!(w.append(b"after").is_err(), "old handles are invalidated");
    }

    #[test]
    fn crash_reverts_unsynced_rename() {
        let fs = MemFs::new();
        let root = Path::new("/db");
        fs.create_dir_all(root).unwrap();
        let mut w = fs.create(&root.join("CURRENT.tmp")).unwrap();
        w.append(b"MANIFEST-1").unwrap();
        w.sync().unwrap();
        fs.sync_dir(root).unwrap();
        fs.rename(&root.join("CURRENT.tmp"), &root.join("CURRENT"))
            .unwrap();

        fs.crash(CrashMode::DropUnsynced);
        assert_eq!(fs.list_dir(root).unwrap(), vec!["CURRENT.tmp".to_string()]);
    }

    #[test]
    fn crash_releases_locks_and_stale_guards_are_harmless() {
        let fs = MemFs::new();
        let root = Path::new("/db");
        fs.create_dir_all(root).unwrap();
        let lock_path = root.join("LOCK");
        let stale = fs.lock_file(&lock_path).unwrap();
        fs.crash(CrashMode::DropUnsynced);
        let fresh = fs.lock_file(&lock_path).unwrap();
        drop(stale); // must not release the new owner's lock
        assert!(fs.lock_file(&lock_path).is_err());
        drop(fresh);
    }

    #[test]
    fn torn_tail_is_a_reproducible_prefix() {
        let run = |seed| {
            let fs = MemFs::new();
            let root = Path::new("/db");
            fs.create_dir_all(root).unwrap();
            let mut w = fs.create(&root.join("wal")).unwrap();
            w.append(b"synced|").unwrap();
            w.sync().unwrap();
            w.append(b"0123456789").unwrap();
            fs.sync_dir(root).unwrap();
            fs.crash(CrashMode::TornTail { seed });
            read_all(&fs, &root.join("wal"))
        };
        let full = b"synced|0123456789";
        for seed in 0..32 {
            let got = run(seed);
            assert!(got.starts_with(b"synced|"));
            assert!(full.starts_with(&got));
            assert_eq!(got, run(seed), "same seed, same outcome");
        }
    }
}
