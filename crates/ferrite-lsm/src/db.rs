//! The database: write path, flush, compaction, point reads and recovery.
//!
//! # Phase 1 concurrency model
//!
//! * Writes (and flushes and compactions, which run inline when the memtable
//!   fills) are serialized by the `write` mutex.
//! * Reads never take that mutex. They clone the current [`ReadView`]
//!   (memtable, immutable memtable, version) and load the visible sequence
//!   number together, under a briefly held `RwLock`.
//!
//! Holding the lock for both is what keeps reads consistent. The view cannot
//! be swapped meanwhile, so everything at or below the sequence number is in
//! it; and the number is no older than any data in the view's tables, so a
//! compaction cannot have discarded the version the reader needs.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use ferrite_cache::{Cache, Policy};
use ferrite_core::fs::{FileLock, FileSystem, StdFs};
use ferrite_core::key::ParsedInternalKey;
use ferrite_core::{Error, InternalKey, Result, SeqNo, ValueKind};
use ferrite_memtable::{Lookup, MemTable};
use ferrite_sstable::{TableBuilder, TableOptions};
use ferrite_wal::{LogReader, LogWriter};

use crate::batch::{BatchEntry, WriteBatch};
use crate::compaction::{self, CompactPointers, Compaction, Outputs};
use crate::filename::{FileKind, LOCK};
use crate::options::{Durability, Options};
use crate::stats::{Counters, Stats, add};
use crate::table_cache::TableCache;
use crate::version_edit::{FileMetaData, VersionEdit};
use crate::version_set::{Version, VersionSet};

/// What a reader needs: an immutable snapshot of the data sources.
#[derive(Debug)]
pub(crate) struct ReadView {
    pub(crate) mem: Arc<MemTable>,
    pub(crate) imm: Option<Arc<MemTable>>,
    pub(crate) version: Arc<Version>,
}

#[derive(Debug)]
struct WriteState {
    mem: Arc<MemTable>,
    wal: LogWriter,
    versions: VersionSet,
    last_seq: SeqNo,
    compact_pointers: CompactPointers,
    /// Set after a failed WAL or MANIFEST write; the database then refuses
    /// writes, because its on-disk state may no longer match memory.
    bg_error: Option<Error>,
}

/// An open database. Share it between threads with `Arc<Db>`.
#[derive(Debug)]
pub struct Db {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    opts: Options,
    write: Mutex<WriteState>,
    view: RwLock<Arc<ReadView>>,
    visible_seq: AtomicU64,
    pub(crate) tables: Arc<TableCache>,
    counters: Counters,
    _lock: FileLock,
}

impl Db {
    /// Opens (or creates) the database at `path` on the real file system.
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        Self::open_with_fs(Arc::new(StdFs), path, opts)
    }

    /// Opens the database at `path` on the given file system.
    pub fn open_with_fs(
        fs: Arc<dyn FileSystem>,
        path: impl AsRef<Path>,
        opts: Options,
    ) -> Result<Db> {
        let dir = path.as_ref().to_path_buf();
        if opts.create_if_missing {
            create_dir_durably(fs.as_ref(), &dir)?;
        } else if !fs.exists(&dir) {
            return Err(Error::invalid_argument(format!(
                "{} does not exist",
                dir.display()
            )));
        }
        let lock = fs.lock_file(&dir.join(LOCK))?;

        let exists = fs.exists(&dir.join(crate::filename::CURRENT));
        if exists && opts.error_if_exists {
            return Err(Error::invalid_argument(format!(
                "{} already exists",
                dir.display()
            )));
        }
        if !exists && !opts.create_if_missing {
            return Err(Error::invalid_argument(format!(
                "no database in {}",
                dir.display()
            )));
        }
        // Tables and WALs are only created once CURRENT is durable, so finding
        // them without it means CURRENT was lost. Creating a new database here
        // would delete them as obsolete.
        if !exists
            && fs.list_dir(&dir)?.iter().any(|name| {
                matches!(
                    FileKind::parse(name),
                    Some(FileKind::Wal(_) | FileKind::Table(_))
                )
            })
        {
            return Err(Error::corruption(format!(
                "{} holds database files but no CURRENT",
                dir.display()
            )));
        }
        let mut versions = if exists {
            VersionSet::recover(Arc::clone(&fs), &dir)?
        } else {
            VersionSet::create(Arc::clone(&fs), &dir)?
        };

        // Replay WAL files that are not yet covered by tables, in order.
        let mem = Arc::new(MemTable::new());
        let mut last_seq = versions.last_sequence();
        let mut wals: Vec<u64> = fs
            .list_dir(&dir)?
            .iter()
            .filter_map(|name| match FileKind::parse(name) {
                Some(FileKind::Wal(n)) if n >= versions.log_number() => Some(n),
                _ => None,
            })
            .collect();
        wals.sort_unstable();
        for n in &wals {
            let file = fs.open_sequential(&dir.join(FileKind::Wal(*n).file_name()))?;
            let mut reader = LogReader::new(file, opts.wal_recovery_mode);
            while let Some(record) = reader.read_record()? {
                let batch = WriteBatch::from_encoded(record)?;
                last_seq = last_seq.max(apply_to_memtable(&mem, &batch)?);
            }
        }

        // Persist recovered data, start a fresh WAL, and record both.
        let blocks = (opts.block_cache_bytes > 0)
            .then(|| Arc::new(Cache::new(opts.block_cache_bytes, Policy::S3Fifo)));
        let tables = Arc::new(TableCache::new(
            Arc::clone(&fs),
            dir.clone(),
            opts.max_open_tables,
            blocks,
        ));
        let mut edit = VersionEdit {
            last_sequence: Some(last_seq),
            ..VersionEdit::default()
        };
        let counters = Counters::default();
        if !mem.is_empty() {
            let number = versions.new_file_number();
            let meta = write_level0_table(fs.as_ref(), &dir, &opts, &mem, number)?;
            add(&counters.levels[0].bytes_written, meta.file_size);
            edit.new_files.push((0, meta));
        }
        let wal_number = versions.new_file_number();
        let wal = LogWriter::new(fs.create(&dir.join(FileKind::Wal(wal_number).file_name()))?);
        fs.sync_dir(&dir)?;
        edit.log_number = Some(wal_number);
        versions.log_and_apply(edit)?;

        let active = Arc::new(MemTable::new());
        let view = ReadView {
            mem: Arc::clone(&active),
            imm: None,
            version: versions.current(),
        };
        let db = Db {
            view: RwLock::new(Arc::new(view)),
            write: Mutex::new(WriteState {
                mem: active,
                wal,
                versions,
                last_seq,
                compact_pointers: CompactPointers::default(),
                bg_error: None,
            }),
            visible_seq: AtomicU64::new(last_seq.get()),
            fs,
            dir,
            opts,
            tables,
            counters,
            _lock: lock,
        };
        db.delete_obsolete_files()?;
        Ok(db)
    }

    fn lock_write(&self) -> MutexGuard<'_, WriteState> {
        self.write.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn read_view(&self) -> (SeqNo, Arc<ReadView>) {
        // Both under the lock; see the module docs.
        let current = self.view.read().unwrap_or_else(|e| e.into_inner());
        let seq = SeqNo::new(self.visible_seq.load(Ordering::Acquire)).expect("valid seqno");
        (seq, Arc::clone(&current))
    }

    fn publish_view(&self, view: ReadView) {
        *self.view.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(view);
    }

    /// Sets `key` to `value` with the default durability.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(key, value);
        self.write(&b)
    }

    /// Removes `key` with the default durability.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        let mut b = WriteBatch::new();
        b.delete(key);
        self.write(&b)
    }

    /// Applies a batch atomically with the default durability.
    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        self.write_with(batch, self.opts.durability)
    }

    /// Applies a batch atomically with the given durability.
    pub fn write_with(&self, batch: &WriteBatch, durability: Durability) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut w = self.lock_write();
        if let Some(e) = &w.bg_error {
            return Err(e.clone());
        }
        let first = w
            .last_seq
            .next()
            .ok_or_else(|| Error::invalid_argument("sequence numbers exhausted"))?;
        let last = SeqNo::new(first.get() + batch.len() as u64 - 1)
            .ok_or_else(|| Error::invalid_argument("sequence numbers exhausted"))?;
        let mut batch = batch.clone();
        batch.set_sequence(first);

        if durability != Durability::None {
            let before = w.wal.bytes_written();
            let logged = w
                .wal
                .add_record(batch.encoded())
                .and_then(|()| match durability {
                    Durability::Sync => w.wal.sync(),
                    _ => w.wal.flush(),
                });
            if let Err(e) = logged {
                w.bg_error = Some(e.clone());
                return Err(e);
            }
            let appended = w.wal.bytes_written() - before;
            add(&self.counters.wal_bytes_written, appended);
        }
        apply_to_memtable(&w.mem, &batch)?;
        let user_bytes: usize = batch
            .iter()
            .map(|entry| match entry {
                BatchEntry::Put { key, value } => key.len() + value.len(),
                BatchEntry::Delete { key } => key.len(),
            })
            .sum();
        add(&self.counters.user_bytes_written, user_bytes as u64);
        w.last_seq = last;
        self.visible_seq.store(last.get(), Ordering::Release);

        if w.mem.approximate_memory_usage() >= self.opts.write_buffer_size {
            self.flush_locked(&mut w)?;
        }
        Ok(())
    }

    /// Writes the memtable to an L0 table, making all previous writes durable
    /// regardless of the durability they were written with.
    pub fn flush(&self) -> Result<()> {
        let mut w = self.lock_write();
        if let Some(e) = &w.bg_error {
            return Err(e.clone());
        }
        self.flush_locked(&mut w)
    }

    fn flush_locked(&self, w: &mut WriteState) -> Result<()> {
        if w.mem.is_empty() {
            return Ok(());
        }
        let result = self
            .try_flush(w)
            .and_then(|()| self.compact_while_needed(w));
        if let Err(e) = &result {
            w.bg_error = Some(e.clone());
        }
        result
    }

    fn try_flush(&self, w: &mut WriteState) -> Result<()> {
        // 1. Freeze the memtable and start a new WAL for later writes.
        let wal_number = w.versions.new_file_number();
        let new_wal = LogWriter::new(self.fs.create(&self.wal_path(wal_number))?);
        let imm = std::mem::replace(&mut w.mem, Arc::new(MemTable::new()));
        let version = w.versions.current();
        self.publish_view(ReadView {
            mem: Arc::clone(&w.mem),
            imm: Some(Arc::clone(&imm)),
            version,
        });

        // 2. Write the table; make it and the new WAL's name durable.
        let table_number = w.versions.new_file_number();
        let meta = write_level0_table(self.fs.as_ref(), &self.dir, &self.opts, &imm, table_number)?;
        self.fs.sync_dir(&self.dir)?;
        add(&self.counters.levels[0].bytes_written, meta.file_size);

        // 3. Commit: the table is live and older WALs are obsolete.
        let edit = VersionEdit {
            log_number: Some(wal_number),
            last_sequence: Some(w.last_seq),
            new_files: vec![(0, meta)],
            ..VersionEdit::default()
        };
        w.versions.log_and_apply(edit)?;
        let old_wal = std::mem::replace(&mut w.wal, new_wal);
        drop(old_wal);
        self.publish_view(ReadView {
            mem: Arc::clone(&w.mem),
            imm: None,
            version: w.versions.current(),
        });

        // 4. Clean up. Failure here only leaves garbage for the next open.
        let _ = self.remove_obsolete(&w.versions);
        Ok(())
    }

    /// Compacts until every level is within its limit.
    fn compact_while_needed(&self, w: &mut WriteState) -> Result<()> {
        loop {
            // Bound to a statement so the version is released immediately;
            // holding it would keep the replaced files from being deleted.
            let picked = compaction::pick(&w.versions.current(), &self.opts, &w.compact_pointers);
            let Some(c) = picked else { break };
            self.compact(w, c)?;
        }
        Ok(())
    }

    fn compact(&self, w: &mut WriteState, c: Compaction) -> Result<()> {
        let into = &self.counters.levels[c.level + 1];
        let outputs = if c.is_trivial_move() {
            add(&into.trivial_moves, 1);
            vec![(*c.inputs[0]).clone()]
        } else {
            let versions = &mut w.versions;
            let outputs = Outputs {
                fs: self.fs.as_ref(),
                dir: &self.dir,
                opts: &self.opts,
                new_file_number: &mut || versions.new_file_number(),
            }
            .merge(&c, &self.tables)?;
            // The new names must be durable before the MANIFEST uses them.
            self.fs.sync_dir(&self.dir)?;
            for (level, files) in [(c.level, &c.inputs), (c.level + 1, &c.next_inputs)] {
                let bytes = files.iter().map(|f| f.file_size).sum();
                add(&self.counters.levels[level].bytes_compacted, bytes);
            }
            add(
                &into.bytes_written,
                outputs.iter().map(|f| f.file_size).sum(),
            );
            outputs
        };
        w.versions.log_and_apply(c.edit(outputs))?;
        w.compact_pointers[c.level] = c.pointer();
        self.publish_view(ReadView {
            mem: Arc::clone(&w.mem),
            imm: None,
            version: w.versions.current(),
        });
        // Failure here only leaves garbage for later.
        let _ = self.remove_obsolete(&w.versions);
        Ok(())
    }

    fn wal_path(&self, number: u64) -> PathBuf {
        self.dir.join(FileKind::Wal(number).file_name())
    }

    fn delete_obsolete_files(&self) -> Result<()> {
        let w = self.lock_write();
        self.remove_obsolete(&w.versions)
    }

    /// Deletes files FerriteDB created that the current state no longer needs.
    /// Unrecognized files are never touched.
    fn remove_obsolete(&self, versions: &VersionSet) -> Result<()> {
        let live = versions.live_files();
        for name in self.fs.list_dir(&self.dir)? {
            let obsolete = match FileKind::parse(&name) {
                Some(FileKind::Wal(n)) => n < versions.log_number(),
                Some(FileKind::Table(n)) | Some(FileKind::Manifest(n)) => !live.contains(&n),
                Some(FileKind::Temp(_)) => true,
                Some(FileKind::Current | FileKind::Lock) | None => false,
            };
            if obsolete {
                if let Some(FileKind::Table(n)) = FileKind::parse(&name) {
                    self.tables.evict(n);
                }
                self.fs.remove_file(&self.dir.join(&name))?;
            }
        }
        Ok(())
    }

    /// Reads the newest value of `key`.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        let (seq, view) = self.read_view();
        add(&self.counters.gets, 1);
        for mem in std::iter::once(&view.mem).chain(view.imm.as_ref()) {
            match mem.get(key, seq) {
                Lookup::Found(v) => return Ok(Some(v)),
                Lookup::Deleted => return Ok(None),
                Lookup::NotFound => {}
            }
        }
        let target = InternalKey::for_lookup(key, seq);
        // L0 files overlap, so try each, newest first. A deeper level has at
        // most one file that can hold the key, and holds older data than the
        // levels above it.
        let version = &view.version;
        let level0 = version.files[0].iter().rev().map(|f| (0, f));
        let deeper = version.files.iter().enumerate().skip(1);
        let deeper = deeper.filter_map(|(n, level)| {
            let file = level.get(level.partition_point(|f| f.largest.user_key() < key))?;
            Some((n, file))
        });
        for (level, f) in level0.chain(deeper) {
            if key < f.smallest.user_key() || key > f.largest.user_key() {
                continue;
            }
            let table = self.tables.get(f.number)?;
            if !table.may_contain(key) {
                add(&self.counters.levels[level].filter_skips, 1);
                continue;
            }
            add(&self.counters.levels[level].tables_searched, 1);
            if let Some((k, v)) = table.seek_entry(target.as_bytes())? {
                let parsed = ParsedInternalKey::parse(&k)
                    .ok_or_else(|| Error::corruption("malformed key in table"))?;
                if parsed.user_key == key {
                    return Ok(match parsed.kind {
                        ValueKind::Put => Some(v),
                        ValueKind::Delete => None,
                    });
                }
            }
        }
        Ok(None)
    }

    /// Sizes and activity per level since the database was opened.
    pub fn stats(&self) -> Stats {
        self.counters.snapshot(&self.read_view().1.version)
    }

    /// Block cache lookups that hit and that missed (diagnostics and tests).
    pub fn block_cache_hits_and_misses(&self) -> (u64, u64) {
        self.tables
            .block_cache()
            .map_or((0, 0), |c| c.hits_and_misses())
    }

    /// Number of live table files at each level (diagnostics and tests).
    pub fn level_file_counts(&self) -> [usize; crate::NUM_LEVELS] {
        let view = self.read_view().1;
        std::array::from_fn(|level| view.version.files[level].len())
    }

    /// Number of live table files (diagnostics and tests).
    pub fn num_table_files(&self) -> usize {
        self.read_view().1.version.num_files()
    }
}

/// Creates `dir` and syncs the parent of every directory this had to create,
/// so that a power failure cannot make the whole database disappear.
fn create_dir_durably(fs: &dyn FileSystem, dir: &Path) -> Result<()> {
    // A filesystem root has no parent and is never created here.
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|p| p.parent().is_some() && !fs.exists(p))
        .collect();
    fs.create_dir_all(dir)?;
    for parent in missing.iter().filter_map(|p| p.parent()) {
        fs.sync_dir(parent)?;
    }
    Ok(())
}

/// Inserts a batch's entries; returns the last sequence number used.
fn apply_to_memtable(mem: &MemTable, batch: &WriteBatch) -> Result<SeqNo> {
    let first = batch.sequence().get();
    let mut last = SeqNo::ZERO;
    for (i, entry) in batch.iter().enumerate() {
        let seq = SeqNo::new(first + i as u64)
            .ok_or_else(|| Error::corruption("batch sequence numbers overflow"))?;
        match entry {
            BatchEntry::Put { key, value } => mem.add(seq, ValueKind::Put, key, value),
            BatchEntry::Delete { key } => mem.add(seq, ValueKind::Delete, key, &[]),
        }
        last = seq;
    }
    Ok(last)
}

/// Writes `mem` to table `number` and returns its metadata. The table file
/// is synced; its directory entry is not.
fn write_level0_table(
    fs: &dyn FileSystem,
    dir: &Path,
    opts: &Options,
    mem: &Arc<MemTable>,
    number: u64,
) -> Result<FileMetaData> {
    use ferrite_core::iter::InternalIterator;

    let path = dir.join(FileKind::Table(number).file_name());
    let build = || -> Result<FileMetaData> {
        let table_opts = TableOptions {
            block_size: opts.block_size,
            bloom_bits_per_key: opts.bloom_bits_per_key,
            ..TableOptions::default()
        };
        let mut builder = TableBuilder::new(fs.create(&path)?, table_opts);
        let mut it = mem.iter();
        it.seek_to_first();
        while it.valid() {
            builder.add(it.key(), it.value())?;
            it.next();
        }
        compaction::finish(number, builder)
    };
    build().inspect_err(|_| {
        let _ = fs.remove_file(&path);
    })
}
