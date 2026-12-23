//! The database: write path, background flush and compaction, point reads
//! and recovery.
//!
//! # Concurrency model
//!
//! * Writes use group commit. Each writer (and each `Db::flush`) joins the
//!   `queue`; the writer at the front is the leader. The leader takes the
//!   writers queued behind it (up to 1 MiB, less for a small leader batch;
//!   a writer asking for stronger durability than the leader, or a flush,
//!   ends the group), and under the `log` lock writes them as one merged
//!   batch: one WAL record, one sync or flush. It then pops the group, hands
//!   every member the result and wakes the next leader. A drop guard does
//!   that last step on every path, including a panic, so leadership is never
//!   lost. A WAL error fails the whole group and sets `bg_error`, after which
//!   every write fails.
//! * Transactional writes ([`Db::write_checked`]) carry a conflict check.
//!   Under `log`, after making room and before numbering the group, the
//!   leader validates members in queue order against the keys written by
//!   members already accepted in the group and the newest version of each
//!   key ([`DbInner::newest_seq`]). Rejected members get their own
//!   `Error::Conflict` and are left out of the WAL record, the durability,
//!   the sequence numbers and the inserts. See `DbInner::validate`.
//! * Memtable inserts within a group run in parallel when
//!   `Options::concurrent_memtable_writes` is on (the default), the group has
//!   more than one member with entries and the accepted followers' batches
//!   total at least `CONCURRENT_INSERT_MIN_BYTES`. After the WAL write the leader gives each
//!   follower an `Arc` to the memtable and the sequence number of its first
//!   entry (numbered as in the merged record), inserts its own batch, and
//!   waits on a [`Latch`] until every follower has inserted and counted it
//!   down. Only then does it publish the group's last sequence number. A
//!   follower that panics counts down through a drop guard and marks the
//!   latch failed; the leader then sets `bg_error` and publishes nothing, so
//!   no reader sees part of a group. The `Group` guard also waits on the
//!   latch, so a panicking leader cannot hand on leadership while followers
//!   are still inserting. Followers get `Done` only after the publish, so a
//!   writer reads its own write. Otherwise the leader inserts the merged
//!   batch itself.
//! * Memtable switch and backpressure. Before writing its group, a leader
//!   makes room (`DbInner::make_room`). With L0 at the slowdown trigger it
//!   first sleeps 1 ms, once, without `state`. If its memtable is full (or
//!   it is a flush request with a non-empty one) it needs a switch, and waits
//!   on `done_cv` while `max_write_buffer_number` memtables already exist or,
//!   for a write, while L0 is at the stop trigger. Such a wait always ends:
//!   the flush thread has a memtable to flush, or (the stop trigger being at
//!   least the compaction trigger) the compaction thread has a compaction to
//!   pick, and both notify `done_cv` after every job, failed ones included.
//!   The switch itself makes the old
//!   WAL durable if it holds unsynced records, creates the new WAL and syncs
//!   the directory (so the new WAL's name is durable before any write in it
//!   is acknowledged), then queues the old memtable as an [`Imm`] that
//!   remembers the new WAL's number, installs a new SuperVersion and wakes
//!   the flush thread. All of this happens between groups, under `log`, so
//!   no follower is inserting into the memtable being frozen.
//! * Background work runs on two threads, `ferrite-flush` and
//!   `ferrite-compact`, which take only the `state` lock and release it for
//!   all table I/O. The flush thread writes immutable memtables to L0
//!   oldest first, one at a time, so L0 order is file number order; each
//!   flush records the WAL of the *next* memtable as the MANIFEST's log
//!   number. The compaction thread picks under `state`, merges without it
//!   and applies under it again. Only the compaction thread removes files
//!   from a version, and a flush only adds L0 files, so the inputs of a
//!   picked compaction stay valid while it runs.
//! * New files are protected from obsolete-file cleanup by `pending_outputs`:
//!   a table's number is recorded there (under `state`) before the file is
//!   created and removed when the edit naming it is applied. Cleanup lists
//!   the directory under `state`, so every file it sees was allocated before
//!   and is pending, live or truly obsolete; it deletes outside the lock.
//! * Errors from a flush, compaction or WAL write set `bg_error`; panics on a
//!   background thread do too, through a drop guard. Setting it wakes every
//!   waiter (stalled leaders, `flush`, `wait_for_compactions`), all of which
//!   wait on `done_cv` and check `bg_error`.
//! * Shutdown: dropping [`Db`] sets `shutting_down`, wakes both condition
//!   variables and joins both threads before the `LOCK` file is released. A
//!   flush in progress completes; a compaction in progress stops at its next
//!   output file or within ~4096 entries and deletes its partial outputs.
//!   Background threads hold `Arc<DbInner>`, never the [`Db`] handle that
//!   owns the lock, and iterators hold only their SuperVersion and the table
//!   cache, so nothing keeps the database locked after `Db` is dropped.
//! * Lock order: `queue` is a leaf, never held while taking another lock
//!   (other than a queued writer's own slot) or doing I/O, and never taken
//!   while holding `log` or `state`. Otherwise `log`, then `state`, then
//!   leaf locks (the snapshot list, table cache, block cache shards, the file
//!   system's own). Taking or dropping a snapshot takes only the snapshot
//!   list; the compaction thread takes it under `state` right after picking
//!   (see [`crate::snapshot`]).
//!   Only a leader takes `log`; nothing takes `log` while holding `state`. A
//!   stalled leader waits on `done_cv` holding `log`, which is safe because
//!   the background threads never need it.
//! * Reads never take a lock. They load the current [`SuperVersion`]
//!   (memtable, immutable memtables, version) from an atomically swapped
//!   pointer, then the visible sequence number. The order, and the invariant
//!   writers keep so that it is enough, are explained in
//!   [`crate::super_version`]. Every SuperVersion is installed under `state`.
//!   Reads at a [`Snapshot`] use the opposite order, which their
//!   registration makes safe (see [`crate::snapshot`]).
//! * A group's inserts all happen before the leader stores the visible
//!   sequence number with `Release` (the latch's `Release` decrement and
//!   `Acquire` wait order followers' inserts); a memtable is frozen only
//!   between groups, and flush and compaction install a new SuperVersion
//!   only after the data in it is visible.

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ferrite_cache::{Cache, Policy};
use ferrite_core::fs::{FileLock, FileSystem, StdFs};
use ferrite_core::key::{LookupKey, ParsedInternalKey};
use ferrite_core::{Error, Result, SeqNo, ValueKind};
use ferrite_memtable::{Lookup, MemTable};
use ferrite_sstable::{TableBuilder, TableOptions};
use ferrite_wal::{LogReader, LogWriter};

use crate::batch::{BatchEntry, WriteBatch};
use crate::blob_cache::BlobCache;
use crate::blob_file::BlobFileBuilder;
use crate::compaction::{self, CompactPointers, Compaction, Outputs};
use crate::filename::{FileKind, LOCK};
use crate::latch::Latch;
use crate::options::{Durability, Options};
use crate::snapshot::{Snapshot, SnapshotList};
use crate::stats::{Counters, Stats, add};
use crate::super_version::{Guard, Published, SuperVersion};
use crate::table_cache::TableCache;
use crate::version_edit::{BlobFileMetaData, FileMetaData, VersionEdit};
use crate::version_set::{Version, VersionSet};
use crate::write_delay::{self, WriteDelay};

/// A frozen memtable waiting to be flushed.
#[derive(Debug, Clone)]
struct Imm {
    mem: Arc<MemTable>,
    /// Memtable ids increase with every switch; `Db::flush` waits by id.
    id: u64,
    /// The WAL started when this memtable was frozen. Once this memtable is
    /// in a table, WALs numbered below it are obsolete.
    next_log: u64,
}

/// The WAL; only the current leader holds this lock.
#[derive(Debug)]
struct LogState {
    wal: LogWriter,
    /// The last sequence number assigned to a write.
    last_seq: SeqNo,
    /// Records were flushed to the OS but not synced. Such a WAL is synced
    /// before a newer one is started, so that a crash can never keep a later
    /// WAL's records while losing an earlier one's.
    unsynced: bool,
    /// Write debt for the proportional delay; see [`write_delay`].
    delay: WriteDelay,
    /// `pending_compaction_bytes` of the version it was computed for, so
    /// that it is recomputed only when the version changes. A weak pointer
    /// does not keep the version's files alive, and keeps the allocation, so
    /// a later version cannot reuse its address.
    pending: (Weak<Version>, u64),
}

/// Everything the background threads share with the write path.
#[derive(Debug)]
struct State {
    /// The memtable that takes writes; changed only under `log` and `state`.
    mem: Arc<MemTable>,
    mem_id: u64,
    /// Immutable memtables, oldest first.
    imms: VecDeque<Imm>,
    versions: VersionSet,
    compact_pointers: CompactPointers,
    /// Table files being written that no version names yet.
    pending_outputs: HashSet<u64>,
    /// Set after a failed WAL, table or MANIFEST write or a panic; the
    /// database then refuses writes, because its on-disk state may no longer
    /// match memory. Background work stops too.
    bg_error: Option<Error>,
    flushing: bool,
    compacting: bool,
    /// Test hook: the compaction thread picks nothing while this is set.
    #[cfg(test)]
    compactions_paused: bool,
    /// Id of the newest memtable written to a table.
    flushed_id: u64,
}

/// An open database. Share it between threads with `Arc<Db>`.
///
/// Dropping it stops the background threads (waiting for a flush in
/// progress, cancelling a compaction) and then releases the `LOCK` file.
#[derive(Debug)]
pub struct Db {
    pub(crate) inner: Arc<DbInner>,
    flush_thread: Option<JoinHandle<()>>,
    compact_thread: Option<JoinHandle<()>>,
    /// Released last, after the threads have been joined.
    _lock: FileLock,
}

/// The shared part of a [`Db`], also held by the background threads.
#[derive(Debug)]
pub(crate) struct DbInner {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    opts: Options,
    /// Writers waiting to commit; the front one is the leader. A leaf lock:
    /// never held while taking another lock or doing I/O.
    queue: Mutex<VecDeque<Arc<Writer>>>,
    log: Mutex<LogState>,
    state: Mutex<State>,
    /// Wakes the background threads: new immutable memtable, new version,
    /// shutdown.
    bg_cv: Condvar,
    /// Wakes waiters: a flush or compaction finished, or `bg_error` was set.
    done_cv: Condvar,
    /// Set (under `state`) when the `Db` is dropped; read without the lock
    /// by a running compaction.
    shutting_down: AtomicBool,
    read: Published<SuperVersion>,
    /// Live snapshots; a leaf lock, taken under `state` by compaction.
    pub(crate) snapshots: SnapshotList,
    pub(crate) tables: Arc<TableCache>,
    /// Open blob files; shared with iterators.
    pub(crate) blobs: Arc<BlobCache>,
    pub(crate) counters: Counters,
    /// Test hook: compaction discards versions as if no snapshot existed.
    #[cfg(test)]
    pub(crate) compaction_ignores_snapshots: AtomicBool,
    /// Test hook: followers panic half-way through a concurrent insert.
    #[cfg(test)]
    pub(crate) panic_in_follower_insert: AtomicBool,
    /// Test hook: replaces [`CONCURRENT_INSERT_MIN_BYTES`]. Starts at 0, so
    /// that tests reach the parallel path with small batches.
    #[cfg(test)]
    pub(crate) concurrent_insert_min_bytes: std::sync::atomic::AtomicUsize,
    /// Test counter: groups whose members inserted concurrently.
    #[cfg(test)]
    pub(crate) concurrent_groups: std::sync::atomic::AtomicUsize,
    /// Test hook: conflict checks ignore writes earlier in the same group.
    #[cfg(test)]
    pub(crate) skip_same_group_check: AtomicBool,
    /// Test hook: the reads of a conflict check fail.
    #[cfg(test)]
    pub(crate) fail_conflict_reads: AtomicBool,
    /// Test hook: when `Some`, every committed write group appends one
    /// [`CommitRecord`] per member. A leaf lock, taken under `log`.
    #[cfg(test)]
    pub(crate) commit_log: Mutex<Option<Vec<CommitRecord>>>,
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
        opts.validate()?;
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
                    Some(FileKind::Wal(_) | FileKind::Table(_) | FileKind::Blob(_))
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

        // Persist recovered data, start a fresh WAL, and record both. This
        // flush runs inline: the background threads start afterwards.
        let blocks = (opts.block_cache_bytes > 0)
            .then(|| Arc::new(Cache::new(opts.block_cache_bytes, Policy::S3Fifo)));
        let tables = Arc::new(TableCache::new(
            Arc::clone(&fs),
            dir.clone(),
            opts.max_open_tables,
            blocks,
        ));
        let blobs = Arc::new(BlobCache::new(
            Arc::clone(&fs),
            dir.clone(),
            opts.max_open_tables,
        ));
        let mut edit = VersionEdit {
            last_sequence: Some(last_seq),
            ..VersionEdit::default()
        };
        let counters = Counters::default();
        if !mem.is_empty() {
            // No cleanup runs before this edit is applied, so the numbers
            // need no protection in `pending_outputs`.
            let number = versions.new_file_number();
            let blob_number = opts
                .blob_value_threshold
                .map(|_| versions.new_file_number());
            let flushed = write_level0_table(fs.as_ref(), &dir, &opts, &mem, number, blob_number)?;
            flushed.add_to(&counters);
            flushed.add_to_edit(&mut edit);
        }
        let wal_number = versions.new_file_number();
        let wal = LogWriter::new(fs.create(&dir.join(FileKind::Wal(wal_number).file_name()))?);
        fs.sync_dir(&dir)?;
        edit.log_number = Some(wal_number);
        versions.log_and_apply(edit)?;

        let active = Arc::new(MemTable::new());
        let sv = SuperVersion {
            mem: Arc::clone(&active),
            imms: Vec::new(),
            version: versions.current(),
        };
        let inner = Arc::new(DbInner {
            read: Published::new(Arc::new(sv), last_seq.get()),
            snapshots: SnapshotList::new(),
            queue: Mutex::new(VecDeque::new()),
            log: Mutex::new(LogState {
                wal,
                last_seq,
                unsynced: false,
                delay: WriteDelay::default(),
                pending: (Weak::new(), 0),
            }),
            state: Mutex::new(State {
                mem: active,
                mem_id: 1,
                imms: VecDeque::new(),
                versions,
                compact_pointers: CompactPointers::default(),
                pending_outputs: HashSet::new(),
                bg_error: None,
                flushing: false,
                compacting: false,
                #[cfg(test)]
                compactions_paused: false,
                flushed_id: 0,
            }),
            bg_cv: Condvar::new(),
            done_cv: Condvar::new(),
            shutting_down: AtomicBool::new(false),
            fs,
            dir,
            opts,
            tables,
            blobs,
            counters,
            #[cfg(test)]
            panic_in_follower_insert: Default::default(),
            #[cfg(test)]
            concurrent_insert_min_bytes: Default::default(),
            #[cfg(test)]
            concurrent_groups: Default::default(),
            #[cfg(test)]
            compaction_ignores_snapshots: AtomicBool::new(false),
            #[cfg(test)]
            skip_same_group_check: AtomicBool::new(false),
            #[cfg(test)]
            fail_conflict_reads: AtomicBool::new(false),
            #[cfg(test)]
            commit_log: Mutex::new(None),
        });
        inner.delete_obsolete_files()?;

        // From here on, dropping `db` (also on an error below) shuts down
        // whatever threads were started.
        let mut db = Db {
            inner,
            flush_thread: None,
            compact_thread: None,
            _lock: lock,
        };
        db.flush_thread = Some(spawn(&db.inner, "ferrite-flush", DbInner::flush_loop)?);
        db.compact_thread = Some(spawn(&db.inner, "ferrite-compact", DbInner::compact_loop)?);
        Ok(db)
    }

    /// Sets `key` to `value` with the default durability.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        self.write_owned(WriteBatch::single_put(key.as_ref(), value.as_ref()))
    }

    /// Removes `key` with the default durability.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        self.write_owned(WriteBatch::single_delete(key.as_ref()))
    }

    /// Applies a batch atomically with the default durability.
    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        self.write_with(batch, self.inner.opts.durability)
    }

    /// Applies a batch atomically with the given durability.
    pub fn write_with(&self, batch: &WriteBatch, durability: Durability) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.enqueue(batch.clone(), durability)
    }

    /// [`write`](Self::write) for a batch the caller is done with, which
    /// saves copying it into the queue.
    fn write_owned(&self, batch: WriteBatch) -> Result<()> {
        debug_assert!(!batch.is_empty());
        self.enqueue(batch, self.inner.opts.durability)
    }

    fn enqueue(&self, batch: WriteBatch, durability: Durability) -> Result<()> {
        self.inner
            .join_queue(Writer::new(Some(batch), durability))
            .map(|_| ())
    }

    /// The durability of writes that do not choose one.
    pub(crate) fn default_durability(&self) -> Durability {
        self.inner.opts.durability
    }

    /// Commits `batch` only if no key it writes, and no key in `read_keys`,
    /// was written by anyone after `snapshot` (first committer wins);
    /// otherwise fails with [`Error::Conflict`] and writes nothing. The
    /// building block for transactions.
    ///
    /// The check runs in the write queue, by the group's leader, so it sees
    /// every write committed before it, including earlier members of its own
    /// group. Taking the snapshot by reference keeps it registered until the
    /// check is over: that is what stops compaction from discarding a
    /// tombstone written after it, which the check must still see.
    pub(crate) fn write_checked(
        &self,
        batch: &WriteBatch,
        durability: Durability,
        snapshot: &Snapshot<'_>,
        read_keys: impl IntoIterator<Item = Vec<u8>>,
    ) -> Result<()> {
        if !std::ptr::eq(snapshot.db(), self) {
            return Err(Error::invalid_argument(
                "the snapshot belongs to another database",
            ));
        }
        // The written keys are checked too: a write-write conflict is a
        // conflict whether or not the caller read the key.
        let mut keys: Vec<Vec<u8>> = read_keys.into_iter().collect();
        keys.extend(batch.iter().map(|e| entry_key(&e).to_vec()));
        keys.sort_unstable();
        keys.dedup();
        if keys.is_empty() {
            return Ok(()); // nothing written, nothing read for update
        }
        let check = ConflictCheck {
            snapshot: snapshot.seqno(),
            keys,
        };
        // A batch with no entries still queues: its reads are validated
        // like anyone else's, and it adds nothing to the WAL record.
        self.inner
            .join_queue(Writer::checked(batch.clone(), durability, check))
            .map(|_| ())
    }

    /// Writes the memtable (and any immutable memtables still waiting) to
    /// L0 tables and waits until they are recorded in the MANIFEST, making
    /// all previous writes durable regardless of the durability they were
    /// written with. Does not wait for the compactions this may trigger;
    /// see [`wait_for_compactions`](Self::wait_for_compactions).
    pub fn flush(&self) -> Result<()> {
        // Through the queue, so it runs between write groups, never inside
        // one; the wait happens after leaving the queue.
        let target = self.inner.join_queue(Writer::new(None, Durability::None))?;
        match target {
            Some(id) => self.inner.wait_for_flush(id),
            None => Ok(()),
        }
    }

    /// Waits until no flush or compaction is pending or running. Returns the
    /// background error if one stops the work.
    pub fn wait_for_compactions(&self) -> Result<()> {
        self.inner.wait_for_compactions()
    }

    /// Reads the newest value of `key`.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        self.inner.get(key.as_ref())
    }

    /// Takes a snapshot of everything written so far. Reads through it
    /// ignore later writes, and compaction keeps what it can see until it is
    /// dropped.
    pub fn snapshot(&self) -> Snapshot<'_> {
        let inner = &self.inner;
        // The number is loaded under the list lock: see `crate::snapshot`.
        let seq = inner.snapshots.acquire(|| inner.read.visible_seq());
        Snapshot::new(
            self,
            SeqNo::new(seq).expect("the visible number came from a SeqNo"),
        )
    }

    /// Sizes and activity per level since the database was opened.
    pub fn stats(&self) -> Stats {
        let inner = &self.inner;
        let snapshots = inner.snapshots.summary();
        let version = &inner.super_version().0.version;
        let mut stats = inner.counters.snapshot(version, snapshots);
        stats.pending_compaction_bytes =
            write_delay::pending_compaction_bytes(version, &inner.opts);
        stats
    }

    /// Block cache lookups that hit and that missed (diagnostics and tests).
    pub fn block_cache_hits_and_misses(&self) -> (u64, u64) {
        self.inner
            .tables
            .block_cache()
            .map_or((0, 0), |c| c.hits_and_misses())
    }

    /// Number of live table files at each level (diagnostics and tests).
    pub fn level_file_counts(&self) -> [usize; crate::NUM_LEVELS] {
        let sv = self.inner.super_version().0;
        std::array::from_fn(|level| sv.version.files[level].len())
    }

    /// Number of live table files (diagnostics and tests).
    pub fn num_table_files(&self) -> usize {
        self.inner.super_version().0.version.num_files()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        {
            // Set under the lock, so a thread that checked the flag and is
            // about to wait cannot miss the wakeup.
            let _st = self.inner.lock_state();
            self.inner.shutting_down.store(true, Ordering::SeqCst);
            self.inner.bg_cv.notify_all();
            self.inner.done_cv.notify_all();
        }
        for thread in [self.flush_thread.take(), self.compact_thread.take()]
            .into_iter()
            .flatten()
        {
            // A panicked thread already recorded its panic as `bg_error`.
            let _ = thread.join();
        }
        // `_lock` is dropped after this, with the threads gone.
    }
}

/// Starts a background thread running `body` on the shared state.
fn spawn(inner: &Arc<DbInner>, name: &str, body: fn(&DbInner)) -> Result<JoinHandle<()>> {
    let inner = Arc::clone(inner);
    let handle = std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || body(&inner))?;
    Ok(handle)
}

/// Records a background thread's panic as `bg_error` and wakes every
/// waiter, so stalled writers and `flush` callers fail instead of hanging.
struct PanicGuard<'a>(&'a DbInner);

impl Drop for PanicGuard<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // The panic released `state` while unwinding, if it was held.
            let mut st = self.0.lock_state();
            st.flushing = false;
            st.compacting = false;
            let e = Error::from(std::io::Error::other("a background thread panicked"));
            self.0.set_bg_error(&mut st, e);
        }
    }
}

impl DbInner {
    fn lock_state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock_log(&self) -> MutexGuard<'_, LogState> {
        self.log.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock_queue(&self) -> MutexGuard<'_, VecDeque<Arc<Writer>>> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait_done<'a>(&self, st: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.done_cv.wait(st).unwrap_or_else(|e| e.into_inner())
    }

    fn shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// Records the first background error and wakes everyone waiting.
    fn set_bg_error(&self, st: &mut State, e: Error) {
        st.bg_error.get_or_insert(e);
        self.done_cv.notify_all();
        self.bg_cv.notify_all();
    }

    /// Writers in the queue, including the current leader (tests only).
    #[cfg(test)]
    pub(crate) fn queue_len(&self) -> usize {
        self.lock_queue().len()
    }

    /// Immutable memtables waiting for (or in) a flush (tests only).
    #[cfg(test)]
    pub(crate) fn imm_count(&self) -> usize {
        self.lock_state().imms.len()
    }

    /// Stops or restarts the picking of new compactions (tests only).
    #[cfg(test)]
    pub(crate) fn pause_compactions(&self, paused: bool) {
        self.lock_state().compactions_paused = paused;
        self.bg_cv.notify_all();
    }

    /// Fails the database as a background job would (tests only).
    #[cfg(test)]
    pub(crate) fn inject_bg_error(&self, e: Error) {
        self.set_bg_error(&mut self.lock_state(), e);
    }

    /// Whether the `Db` is being dropped (tests only).
    #[cfg(test)]
    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down()
    }

    /// Runs an obsolete-file cleanup now (tests only).
    #[cfg(test)]
    pub(crate) fn remove_obsolete_files(&self) -> Result<()> {
        self.delete_obsolete_files()
    }

    /// The current version and the MANIFEST's feature bits (tests only).
    #[cfg(test)]
    pub(crate) fn current_version(&self) -> (Arc<crate::version_set::Version>, u64) {
        let st = self.lock_state();
        (st.versions.current(), st.versions.features())
    }

    /// The current SuperVersion and the sequence number to read it at, for
    /// a short read. See [`crate::super_version`] for the load order.
    pub(crate) fn super_version(&self) -> (Guard<SuperVersion>, SeqNo) {
        let (sv, seq) = self.read.load();
        (sv, SeqNo::new(seq).expect("valid seqno"))
    }

    /// Like [`super_version`](Self::super_version), for reads that outlive
    /// the call, such as iterators.
    pub(crate) fn super_version_full(&self) -> (Arc<SuperVersion>, SeqNo) {
        let (sv, seq) = self.read.load_full();
        (sv, SeqNo::new(seq).expect("valid seqno"))
    }

    /// The current SuperVersion alone, for a read at a registered snapshot.
    pub(crate) fn current_super_version(&self) -> Guard<SuperVersion> {
        self.read.current()
    }

    /// Like [`current_super_version`](Self::current_super_version), for
    /// iterators.
    pub(crate) fn current_super_version_full(&self) -> Arc<SuperVersion> {
        self.read.current_full()
    }

    /// The oldest sequence number a read may still use, for a compaction
    /// just picked. Called under `state`; takes the snapshot list.
    fn smallest_snapshot(&self) -> SeqNo {
        let visible = || self.read.visible_seq();
        #[cfg(test)]
        let seq = if self.compaction_ignores_snapshots.load(Ordering::Relaxed) {
            visible()
        } else {
            self.snapshots.smallest(visible)
        };
        #[cfg(not(test))]
        let seq = self.snapshots.smallest(visible);
        SeqNo::new(seq).expect("the visible number came from a SeqNo")
    }

    /// Installs a SuperVersion built from `st`. Called with `state` held, so
    /// installs are ordered; everything in its immutable parts must already
    /// be visible.
    fn install_super_version(&self, st: &State) {
        self.read.install(Arc::new(SuperVersion {
            mem: Arc::clone(&st.mem),
            imms: st.imms.iter().rev().map(|i| Arc::clone(&i.mem)).collect(),
            version: st.versions.current(),
        }));
    }

    /// Queues `writer` and returns once its group has been committed, leading
    /// that group itself if it reaches the front of the queue first. For a
    /// flush request, returns the memtable id to wait for, if any.
    fn join_queue(&self, writer: Writer) -> Result<Option<u64>> {
        let writer = Arc::new(writer);
        let pos = {
            let mut q = self.lock_queue();
            q.push_back(Arc::clone(&writer));
            q.len()
        };
        if pos != 1 {
            let spin = should_spin(writer.durability, pos);
            // Waiting time only (spinning included): the insert between two
            // waits is left out.
            let mut waited = Duration::ZERO;
            loop {
                let start = Instant::now();
                let wakeup = writer.wait(spin);
                waited += start.elapsed();
                match wakeup {
                    // A leader committed our batch.
                    Wakeup::Done(result) => {
                        add(&self.counters.follower_wait_nanos, waited.as_nanos() as u64);
                        return result.map(|()| None);
                    }
                    Wakeup::Insert(task) => self.insert_as_follower(&writer, task),
                    Wakeup::Leader => break,
                }
            }
        }
        // From here on, `group` hands leadership on however we leave,
        // including by panic.
        let mut group = Group {
            db: self,
            members: vec![writer],
            latch: None,
            rejected: Vec::new(),
            result: None,
        };
        self.gather(&mut group.members);
        let result = self.commit_group(&group.members, &mut group.latch, &mut group.rejected);
        group.result = Some(result.clone().map(|_| ()));
        // A leader whose own conflict check failed gets its own error; the
        // group's result is for the members that were accepted.
        if let Some(Some(e)) = group.rejected.first() {
            return Err(e.clone());
        }
        result
    }

    /// A follower inserts its own batch for its leader, then counts down the
    /// group's latch. It then still waits for the leader's `Done`, which
    /// comes only after the group is visible.
    fn insert_as_follower(&self, writer: &Writer, task: InsertTask) {
        // Counts down on every exit, a panic included, so the leader never
        // waits forever; `ok` stays false unless the insert finished.
        let mut done = CountDown {
            latch: &task.latch,
            ok: false,
        };
        let batch = writer.batch_lock().take().expect("followers are writes");
        #[cfg(test)]
        if self.panic_in_follower_insert.load(Ordering::SeqCst) {
            // Half-way: one entry in, the rest not.
            let _ = apply_entries(&task.mem, task.first, batch.iter().take(1));
            panic!("injected follower insert panic");
        }
        done.ok = apply_entries(&task.mem, task.first, batch.iter()).is_ok();
    }

    /// Adds the writers queued behind the leader that may share its commit.
    fn gather(&self, members: &mut Vec<Arc<Writer>>) {
        let leader = Arc::clone(&members[0]);
        if leader.is_flush {
            return; // a flush runs alone
        }
        // Do not slow a small write down much by making it wait for big ones.
        let max = if leader.size <= SMALL_GROUP_SLACK {
            leader.size + SMALL_GROUP_SLACK
        } else {
            MAX_GROUP_BYTES
        };
        let mut size = leader.size;
        let q = self.lock_queue();
        debug_assert!(q.front().is_some_and(|f| Arc::ptr_eq(f, &leader)));
        for w in q.iter().skip(1) {
            // A follower that needs a stronger guarantee than the leader
            // asked for, or a flush, starts the next group instead.
            if w.is_flush || strength(w.durability) > strength(leader.durability) {
                break;
            }
            size += w.size;
            if size > max {
                break;
            }
            members.push(Arc::clone(w));
        }
    }

    /// Commits a group: one WAL record and at most one sync for all of it,
    /// then the memtable. If followers insert their own batches, `latch` is
    /// set to the latch they count down, so that the [`Group`] guard can wait
    /// for them even after a panic.
    ///
    /// Members with a conflict check are validated first (see
    /// [`validate`](Self::validate)); `rejected` receives the outcome, and
    /// stays empty when no member has a check. A rejected member is left out
    /// of everything that follows: the merged batch, the group's durability,
    /// the sequence numbers and the memtable inserts. The result applies to
    /// every accepted member.
    ///
    /// A flush request (always alone) switches a non-empty memtable and
    /// returns the id of the newest memtable it must wait for.
    fn commit_group(
        &self,
        members: &[Arc<Writer>],
        latch: &mut Option<Arc<Latch>>,
        rejected: &mut Vec<Option<Error>>,
    ) -> Result<Option<u64>> {
        let mut log = self.lock_log();
        let is_flush = members[0].is_flush;
        let mem = {
            let (st, switched) = self.make_room(&mut log, is_flush, members)?;
            if is_flush {
                debug_assert!(members.len() == 1 && members[0].check.is_none());
                return Ok(switched.or_else(|| st.imms.back().map(|imm| imm.id)));
            }
            Arc::clone(&st.mem)
        };
        // Every earlier group was published or failed, and a failed one set
        // `bg_error`, which `make_room` checked: what readers see is exactly
        // what has been written.
        debug_assert_eq!(
            self.read.visible_seq(),
            log.last_seq.get(),
            "a write group found an earlier group unpublished"
        );
        self.validate(members, rejected);
        let accepted = |i: usize| rejected.get(i).is_none_or(Option::is_none);

        let leader_batch = members[0]
            .batch_lock()
            .take()
            .expect("only flush requests have no batch");
        let (mut batch, leader_len) = if accepted(0) {
            let len = leader_batch.len();
            (leader_batch, len)
        } else {
            (WriteBatch::new(), 0)
        };
        // Members that insert entries of their own, and how much of the
        // group the followers among them bring.
        let mut inserters = usize::from(leader_len > 0);
        let mut follower_bytes = 0;
        // Followers keep their own batches: with concurrent inserts each
        // inserts its own. The merged batch, in queue order, is the WAL record.
        for (i, m) in members.iter().enumerate().skip(1) {
            if accepted(i) {
                let follower = m.batch_lock();
                let follower = follower.as_ref().expect("followers are writes");
                if !follower.is_empty() {
                    inserters += 1;
                    follower_bytes += m.size;
                }
                batch.append(follower);
            }
        }
        #[cfg(test)]
        let records = self.commit_records(members, accepted, leader_len, log.last_seq.get());
        if batch.is_empty() {
            // Everyone was rejected, or only empty batches were accepted:
            // no WAL record, no sequence number.
            #[cfg(test)]
            self.log_commits(records);
            return Ok(None);
        }
        // The join rule keeps followers no stronger than the leader, but be
        // explicit: the group gets the strongest durability any accepted
        // member asked for.
        let durability = members
            .iter()
            .enumerate()
            .filter(|&(i, _)| accepted(i))
            .map(|(_, m)| m.durability)
            .max_by_key(|d| strength(*d))
            .expect("a non-empty batch has an accepted member");

        let first = log
            .last_seq
            .next()
            .ok_or_else(|| Error::invalid_argument("sequence numbers exhausted"))?;
        let last = first
            .get()
            .checked_add(batch.len() as u64 - 1)
            .and_then(SeqNo::new)
            .ok_or_else(|| Error::invalid_argument("sequence numbers exhausted"))?;
        batch.set_sequence(first);

        if durability != Durability::None {
            let before = log.wal.bytes_written();
            let logged = log
                .wal
                .add_record(batch.encoded())
                .and_then(|()| match durability {
                    Durability::Sync => log.wal.sync(),
                    _ => log.wal.flush(),
                });
            if let Err(e) = logged {
                self.set_bg_error(&mut self.lock_state(), e.clone());
                return Err(e);
            }
            // A sync covers everything appended before it.
            log.unsynced = durability != Durability::Sync;
            let appended = log.wal.bytes_written() - before;
            add(&self.counters.wal_bytes_written, appended);
        }
        let concurrent = self.opts.concurrent_memtable_writes
            && inserters > 1
            && follower_bytes >= self.concurrent_insert_min_bytes();
        if concurrent {
            // Each accepted member inserts its own batch on its own thread,
            // numbered as in the merged record. Followers get their own `Arc`
            // to the memtable; it cannot be switched anyway while we hold
            // `log`.
            #[cfg(test)]
            self.concurrent_groups.fetch_add(1, Ordering::SeqCst);
            let group_latch = Arc::new(Latch::new());
            *latch = Some(Arc::clone(&group_latch));
            let mut next = first.get() + leader_len as u64;
            for (i, m) in members.iter().enumerate().skip(1) {
                let len = m.batch_lock().as_ref().map_or(0, WriteBatch::len);
                if !accepted(i) || len == 0 {
                    continue; // nothing of it is in the record
                }
                let task = InsertTask {
                    mem: Arc::clone(&mem),
                    first: SeqNo::new(next).expect("within the checked group range"),
                    latch: Arc::clone(&group_latch),
                };
                next += len as u64;
                // Count before handing out, so the count never drops below
                // the number of inserts still running.
                group_latch.add();
                m.set(Slot::Insert(task));
            }
            let leader_ok = apply_entries(&mem, first, batch.iter().take(leader_len)).is_ok();
            let wait_start = Instant::now();
            let followers_ok = group_latch.wait();
            let waited = wait_start.elapsed().as_nanos() as u64;
            add(&self.counters.leader_latch_wait_nanos, waited);
            if !(leader_ok && followers_ok) {
                let e = Error::from(std::io::Error::other(
                    "a write group member failed while inserting into the memtable",
                ));
                // Part of the group is in the memtable, unpublished; refuse
                // writes as after a WAL error. Nothing is made visible.
                self.set_bg_error(&mut self.lock_state(), e.clone());
                return Err(e);
            }
        } else if let Err(e) = apply_to_memtable(&mem, &batch) {
            // The group is in the WAL and maybe partly in the memtable, so
            // memory no longer matches the log: refuse writes, as above.
            self.set_bg_error(&mut self.lock_state(), e.clone());
            return Err(e);
        }
        let user_bytes: usize = batch
            .iter()
            .map(|entry| match entry {
                BatchEntry::Put { key, value } => key.len() + value.len(),
                BatchEntry::Delete { key } => key.len(),
            })
            .sum();
        add(&self.counters.user_bytes_written, user_bytes as u64);
        let turned_away = rejected.iter().filter(|r| r.is_some()).count();
        add(&self.counters.write_groups, 1);
        add(
            &self.counters.grouped_writers,
            (members.len() - turned_away) as u64,
        );
        if concurrent {
            add(&self.counters.concurrent_insert_groups, 1);
        }
        log.last_seq = last;
        // After every member's memtable insert (the latch is at zero), so a
        // reader that sees `last` sees the whole group.
        self.read.publish_seq(last.get());
        #[cfg(test)]
        self.log_commits(records);
        Ok(None)
    }

    /// Bytes of follower batches from which a group inserts in parallel.
    fn concurrent_insert_min_bytes(&self) -> usize {
        #[cfg(test)]
        return self.concurrent_insert_min_bytes.load(Ordering::Relaxed);
        #[cfg(not(test))]
        CONCURRENT_INSERT_MIN_BYTES
    }

    /// Test hook: the [`CommitRecord`]s of a group about to be numbered from
    /// `last + 1`, or `None` if `commit_log` is off. Called after the merge,
    /// while every accepted follower still holds its batch.
    #[cfg(test)]
    fn commit_records(
        &self,
        members: &[Arc<Writer>],
        accepted: impl Fn(usize) -> bool,
        leader_len: usize,
        last: u64,
    ) -> Option<Vec<CommitRecord>> {
        self.commit_log.lock().unwrap().as_ref()?;
        let mut point = last;
        let records = members
            .iter()
            .enumerate()
            .map(|(i, m)| {
                let accepted = accepted(i);
                let len = match (accepted, i) {
                    (false, _) => 0,
                    (true, 0) => leader_len,
                    (true, _) => m.batch_lock().as_ref().map_or(0, WriteBatch::len),
                } as u64;
                let record = CommitRecord {
                    tag: m.tag,
                    accepted,
                    point,
                    len,
                };
                point += len;
                record
            })
            .collect();
        Some(records)
    }

    /// Test hook: appends a committed group's records to `commit_log`.
    #[cfg(test)]
    fn log_commits(&self, records: Option<Vec<CommitRecord>>) {
        if let (Some(records), Some(log)) = (records, self.commit_log.lock().unwrap().as_mut()) {
            log.extend(records);
        }
    }

    /// Runs the conflict checks of a group's members, in queue order, and
    /// pushes each member's outcome to `rejected` (`Some` with its error if
    /// rejected) up to the last member with a check. Does nothing, and
    /// allocates nothing, if no member has one. Called holding `log`, after
    /// [`make_room`](Self::make_room), before sequence numbers are assigned.
    ///
    /// A checked member is rejected if a key it checks was written by a
    /// member accepted before it in this group (plain writes included), or
    /// has a version newer than its snapshot. Holding `log` makes this
    /// exact: every write committed before the group is published, nothing
    /// else can commit until we are done, and the version a later write left
    /// is never discarded while the snapshot is registered (compaction keeps
    /// the newest version of a key if it is newer than the oldest snapshot,
    /// tombstones included), which the caller of
    /// [`Db::write_checked`] guarantees until its write returns.
    ///
    /// A read error rejects only the member whose check hit it.
    fn validate(&self, members: &[Arc<Writer>], rejected: &mut Vec<Option<Error>>) {
        let Some(last_checked) = members.iter().rposition(|m| m.check.is_some()) else {
            return;
        };
        let sv = self.current_super_version();
        // The batches of the members that can conflict with a later one.
        // Locked, not copied; nobody else touches a queued batch until the
        // leader hands out inserts, after this.
        let batches: Vec<MutexGuard<'_, Option<WriteBatch>>> = members[..last_checked]
            .iter()
            .map(|m| m.batch_lock())
            .collect();
        // User keys written by the members accepted so far.
        let mut written: HashSet<&[u8]> = HashSet::new();
        for (i, m) in members[..=last_checked].iter().enumerate() {
            let outcome = m
                .check
                .as_ref()
                .and_then(|check| self.check_conflicts(&sv, check, &written));
            let ok = outcome.is_none();
            rejected.push(outcome);
            if ok && i < last_checked {
                let batch = batches[i].as_ref().expect("members are writes");
                written.extend(batch.iter().map(|e| entry_key(&e)));
            }
        }
    }

    /// One member's conflict check; returns why it is rejected, if it is.
    fn check_conflicts(
        &self,
        sv: &SuperVersion,
        check: &ConflictCheck,
        written: &HashSet<&[u8]>,
    ) -> Option<Error> {
        #[cfg(test)]
        let skip_same_group = self.skip_same_group_check.load(Ordering::SeqCst);
        #[cfg(not(test))]
        let skip_same_group = false;
        if !skip_same_group && check.keys.iter().any(|k| written.contains(k.as_slice())) {
            return Some(Error::Conflict);
        }
        for key in &check.keys {
            #[cfg(test)]
            if self.fail_conflict_reads.load(Ordering::SeqCst) {
                return Some(Error::from(std::io::Error::other(
                    "injected conflict check read error",
                )));
            }
            match self.newest_seq(sv, key) {
                Ok(Some(seq)) if seq > check.snapshot => return Some(Error::Conflict),
                Ok(_) => {}
                Err(e) => return Some(e),
            }
        }
        None
    }

    /// Gets the database ready for a leader's group, applying backpressure,
    /// and switches the memtable if it is full (for a flush request: if it
    /// is not empty). Returns with `state` locked, and the id of the frozen
    /// memtable if there was a switch. Called between groups, holding `log`.
    ///
    /// Only a switch can wait: a write that fits in the memtable goes ahead
    /// even with L0 at the stop trigger. A flush request is never slowed or
    /// stopped by L0; it waits only for room in the immutable queue, which
    /// needs nothing but the flush thread.
    ///
    /// Under compaction pressure a write group (`members`) is charged for its
    /// bytes and may sleep first, once, without the state lock (see
    /// [`write_delay`]).
    fn make_room<'a>(
        &'a self,
        log: &mut LogState,
        is_flush: bool,
        members: &[Arc<Writer>],
    ) -> Result<(MutexGuard<'a, State>, Option<u64>)> {
        let max_memtables = self.opts.max_write_buffer_number.max(2);
        let mut may_delay = !is_flush;
        let mut stopped_at: Option<Instant> = None;
        let mut st = self.lock_state();
        let switch = loop {
            if let Some(e) = &st.bg_error {
                break Err(e.clone());
            }
            let version = st.versions.current();
            let level0 = version.files[0].len();
            if may_delay {
                may_delay = false;
                if let Some(sleep) = self.charge_delay(log, &version, members) {
                    drop(st);
                    add(&self.counters.slowdowns, 1);
                    let start = Instant::now();
                    std::thread::sleep(sleep);
                    let slept = start.elapsed();
                    log.delay.paid(slept);
                    let micros = slept.as_micros() as u64;
                    add(&self.counters.stall_micros, micros);
                    add(&self.counters.delay_micros, micros);
                    st = self.lock_state();
                    continue;
                }
            }
            drop(version);
            let full = st.mem.approximate_memory_usage() >= self.opts.write_buffer_size;
            if st.mem.is_empty() || !(is_flush || full) {
                break Ok(false);
            }
            let queue_full = st.imms.len() + 1 >= max_memtables;
            let level0_full = !is_flush && level0 >= self.opts.level0_stop_writes_trigger;
            if !(queue_full || level0_full) {
                break Ok(true);
            }
            // Checked and waited for under one hold of `state`, so the
            // notification that follows any change to either cannot be missed.
            if stopped_at.is_none() {
                stopped_at = Some(Instant::now());
                add(&self.counters.stops, 1);
            }
            st = self.wait_done(st);
        };
        if let Some(start) = stopped_at {
            add(&self.counters.stall_micros, micros_since(start));
        }
        if !switch? {
            return Ok((st, None));
        }
        let (st, id) = self.switch_memtable(log, st)?;
        Ok((st, Some(id)))
    }

    /// Charges a write group for its bytes against the proportional write
    /// delay, and returns how long its leader must sleep, if at all.
    /// Without pressure this is two comparisons (and, once per new version,
    /// a sum of level sizes), and resets the debt.
    fn charge_delay(
        &self,
        log: &mut LogState,
        version: &Arc<Version>,
        members: &[Arc<Writer>],
    ) -> Option<Duration> {
        if !std::ptr::eq(log.pending.0.as_ptr(), Arc::as_ptr(version)) {
            let bytes = write_delay::pending_compaction_bytes(version, &self.opts);
            log.pending = (Arc::downgrade(version), bytes);
        }
        let p = write_delay::pressure(version.files[0].len(), log.pending.1, &self.opts);
        let mut bytes = 0;
        if p > 0.0 {
            add(&self.counters.delayed_groups, 1);
            bytes = members.iter().map(|m| m.size as u64).sum();
        }
        log.delay.charge(p, bytes, &self.opts)
    }

    /// Freezes the active memtable and starts a new one with a new WAL.
    /// Called by [`make_room`](Self::make_room), which has checked that there
    /// is room for another memtable. Returns the frozen memtable's id with
    /// `state` locked again.
    fn switch_memtable<'a>(
        &'a self,
        log: &mut LogState,
        mut st: MutexGuard<'a, State>,
    ) -> Result<(MutexGuard<'a, State>, u64)> {
        let number = st.versions.new_file_number();
        drop(st);

        // A later WAL must never be durable while an earlier one loses
        // acknowledged records: Buffered records in the old WAL are synced
        // before the new WAL can take a Sync write.
        if log.unsynced {
            if let Err(e) = log.wal.sync() {
                self.set_bg_error(&mut self.lock_state(), e.clone());
                return Err(e);
            }
            log.unsynced = false;
        }
        // The new WAL's name is durable before any write in it is
        // acknowledged. Nothing has changed yet if this fails.
        let path = self.wal_path(number);
        let created = self
            .fs
            .create(&path)
            .and_then(|file| self.fs.sync_dir(&self.dir).map(|()| file));
        let file = match created {
            Ok(file) => file,
            Err(e) => {
                let _ = self.fs.remove_file(&path);
                return Err(e);
            }
        };
        // The old WAL is complete (every group flushed or synced it).
        log.wal = LogWriter::new(file);

        let mut st = self.lock_state();
        let old = std::mem::replace(&mut st.mem, Arc::new(MemTable::new()));
        let id = st.mem_id;
        st.mem_id += 1;
        st.imms.push_back(Imm {
            mem: old,
            id,
            next_log: number,
        });
        // Every entry of the frozen memtable is visible: we are between groups.
        self.install_super_version(&st);
        self.bg_cv.notify_all();
        Ok((st, id))
    }

    /// Waits until memtable `id` is in a table, or a background error.
    fn wait_for_flush(&self, id: u64) -> Result<()> {
        let mut st = self.lock_state();
        loop {
            if st.flushed_id >= id {
                return Ok(());
            }
            if let Some(e) = &st.bg_error {
                return Err(e.clone());
            }
            st = self.wait_done(st);
        }
    }

    fn wait_for_compactions(&self) -> Result<()> {
        let mut st = self.lock_state();
        loop {
            if let Some(e) = &st.bg_error {
                return Err(e.clone());
            }
            let idle = st.imms.is_empty()
                && !st.flushing
                && !st.compacting
                && compaction::pick(&st.versions.current(), &self.opts, &st.compact_pointers)
                    .is_none();
            if idle {
                return Ok(());
            }
            st = self.wait_done(st);
        }
    }

    /// The flush thread: writes immutable memtables to L0, oldest first.
    fn flush_loop(&self) {
        let _guard = PanicGuard(self);
        let mut st = self.lock_state();
        loop {
            while !self.shutting_down() && (st.imms.is_empty() || st.bg_error.is_some()) {
                st = self.bg_cv.wait(st).unwrap_or_else(|e| e.into_inner());
            }
            if self.shutting_down() {
                // Unflushed memtables are in their WALs (or, if written
                // without one, lost on close as documented).
                return;
            }
            st = self.flush_oldest(st);
        }
    }

    fn flush_oldest<'a>(&'a self, mut st: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        let imm = st.imms.front().cloned().expect("an immutable memtable");
        let number = st.versions.new_file_number();
        st.pending_outputs.insert(number);
        // Reserved whenever separation is on; it stays unused (and the file
        // is never created) if no value is large enough.
        let blob_number = self.opts.blob_value_threshold.map(|_| {
            let b = st.versions.new_file_number();
            st.pending_outputs.insert(b);
            b
        });
        st.flushing = true;
        drop(st);

        // The files and their directory entries are durable before the
        // MANIFEST names them.
        let written = if imm.mem.is_empty() {
            Ok(None)
        } else {
            write_level0_table(
                self.fs.as_ref(),
                &self.dir,
                &self.opts,
                &imm.mem,
                number,
                blob_number,
            )
            .and_then(|flushed| self.fs.sync_dir(&self.dir).map(|()| Some(flushed)))
        };

        let mut st = self.lock_state();
        let result = written.and_then(|flushed| {
            let mut edit = VersionEdit {
                // WALs before the next memtable's hold nothing unflushed.
                log_number: Some(imm.next_log),
                // Every entry of `imm` is at or below the visible number.
                last_sequence: SeqNo::new(self.read.visible_seq()),
                ..VersionEdit::default()
            };
            if let Some(flushed) = &flushed {
                flushed.add_to_edit(&mut edit);
            }
            st.versions.log_and_apply(edit)?;
            if let Some(flushed) = &flushed {
                flushed.add_to(&self.counters);
            }
            Ok(())
        });
        st.pending_outputs.remove(&number);
        if let Some(b) = blob_number {
            st.pending_outputs.remove(&b);
        }
        match result {
            Ok(()) => {
                let flushed = st.imms.pop_front();
                debug_assert_eq!(flushed.map(|i| i.id), Some(imm.id));
                self.install_super_version(&st);
                self.bg_cv.notify_all(); // the compaction thread
                st = self.remove_obsolete(st);
                st.flushed_id = imm.id;
            }
            Err(e) => self.set_bg_error(&mut st, e),
        }
        st.flushing = false;
        self.done_cv.notify_all();
        st
    }

    /// The compaction thread: compacts while any level is over its limit.
    fn compact_loop(&self) {
        let _guard = PanicGuard(self);
        let mut st = self.lock_state();
        loop {
            let c = loop {
                if self.shutting_down() {
                    return;
                }
                #[cfg(test)]
                let paused = st.compactions_paused;
                #[cfg(not(test))]
                let paused = false;
                if st.bg_error.is_none() && !paused {
                    // A temporary: holding the version would keep the files
                    // it lists from being deleted.
                    let picked =
                        compaction::pick(&st.versions.current(), &self.opts, &st.compact_pointers);
                    if let Some(mut c) = picked {
                        // Right after the pick, under `state` and then the
                        // snapshot list: see `crate::snapshot`.
                        c.smallest_snapshot = self.smallest_snapshot();
                        break c;
                    }
                }
                st = self.bg_cv.wait(st).unwrap_or_else(|e| e.into_inner());
            };
            st.compacting = true;
            st = self.compact(st, c);
            st.compacting = false;
            self.done_cv.notify_all();
        }
    }

    fn compact<'a>(
        &'a self,
        mut st: MutexGuard<'a, State>,
        c: Compaction,
    ) -> MutexGuard<'a, State> {
        let into = &self.counters.levels[c.level + 1];
        let result = if c.is_trivial_move() {
            add(&into.trivial_moves, 1);
            st.versions.log_and_apply(c.trivial_move_edit())
        } else {
            drop(st);
            let mut allocated = Vec::new();
            let merged = {
                // Briefly takes `state` per output file; the number is
                // pending before the file exists.
                let mut new_file_number = || {
                    let mut st = self.lock_state();
                    let n = st.versions.new_file_number();
                    st.pending_outputs.insert(n);
                    allocated.push(n);
                    n
                };
                let stop = || self.shutting_down.load(Ordering::Relaxed);
                Outputs {
                    fs: self.fs.as_ref(),
                    dir: &self.dir,
                    opts: &self.opts,
                    new_file_number: &mut new_file_number,
                    stop: &stop,
                    blobs: &self.blobs,
                }
                .merge(&c, &self.tables)
            };
            // The new names must be durable before the MANIFEST uses them.
            let merged = merged.and_then(|outputs| self.fs.sync_dir(&self.dir).map(|()| outputs));
            st = self.lock_state();
            let result = merged.and_then(|outputs| {
                for (level, files) in [(c.level, &c.inputs), (c.level + 1, &c.next_inputs)] {
                    let bytes = files.iter().map(|f| f.file_size).sum();
                    add(&self.counters.levels[level].bytes_compacted, bytes);
                }
                add(
                    &into.bytes_written,
                    outputs.tables.iter().map(|f| f.file_size).sum(),
                );
                let blob_bytes = outputs.blobs.iter().map(|b| b.file_size).sum();
                let relocated = outputs.relocated_bytes;
                st.versions.log_and_apply(c.edit(outputs))?;
                add(&self.counters.blob_bytes_written, blob_bytes);
                add(&self.counters.blob_bytes_relocated, relocated);
                if c.forced_blob_gc {
                    add(&self.counters.blob_gc_compactions, 1);
                }
                Ok(())
            });
            for n in allocated {
                st.pending_outputs.remove(&n);
            }
            result
        };
        match result {
            Ok(()) => {
                st.compact_pointers[c.level] = c.pointer();
                self.install_super_version(&st);
                st = self.remove_obsolete(st);
            }
            // Cancelled by shutdown: the partial outputs are already gone.
            Err(_) if self.shutting_down() => {}
            Err(e) => self.set_bg_error(&mut st, e),
        }
        st
    }

    fn wal_path(&self, number: u64) -> PathBuf {
        self.dir.join(FileKind::Wal(number).file_name())
    }

    /// Names of files FerriteDB created that nothing needs any more. Must be
    /// called with `state` held: a file allocated later is not listed, and
    /// one allocated earlier is live, pending or truly obsolete.
    /// Unrecognized files are never touched.
    fn obsolete_files(&self, st: &State) -> Result<Vec<String>> {
        let mut live = st.versions.live_files();
        live.extend(&st.pending_outputs);
        let log_number = st.versions.log_number();
        Ok(self
            .fs
            .list_dir(&self.dir)?
            .into_iter()
            .filter(|name| match FileKind::parse(name) {
                Some(FileKind::Wal(n)) => n < log_number,
                Some(FileKind::Table(n) | FileKind::Blob(n) | FileKind::Manifest(n)) => {
                    !live.contains(&n)
                }
                Some(FileKind::Temp(_)) => true,
                Some(FileKind::Current | FileKind::Lock) | None => false,
            })
            .collect())
    }

    /// Deletes `names`; another cleanup may have deleted some already. A
    /// file that cannot be deleted (on Windows, for example, one that another
    /// process holds open without sharing delete access) does not stop the
    /// others; the first such error is returned once all were tried, and the
    /// file is tried again by a later cleanup.
    pub(crate) fn delete_files(&self, names: Vec<String>) -> Result<()> {
        let mut first_error = None;
        for name in names {
            match FileKind::parse(&name) {
                Some(FileKind::Table(n)) => self.tables.evict(n),
                Some(FileKind::Blob(n)) => self.blobs.evict(n),
                _ => {}
            }
            match self.fs.remove_file(&self.dir.join(&name)) {
                Err(e) if e.io_kind() != Some(std::io::ErrorKind::NotFound) => {
                    first_error.get_or_insert(e);
                }
                _ => {}
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Lists obsolete files under `state`, then deletes them without it.
    /// Failure only leaves garbage for later, so errors are ignored.
    fn remove_obsolete<'a>(&'a self, st: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        let names = self.obsolete_files(&st);
        drop(st);
        if let Ok(names) = names {
            let _ = self.delete_files(names);
        }
        self.lock_state()
    }

    fn delete_obsolete_files(&self) -> Result<()> {
        let names = self.obsolete_files(&self.lock_state())?;
        self.delete_files(names)
    }

    /// Reads the newest value of `key`.
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // A guard, not an `Arc` clone: see "Guards and file deletion" in
        // `super_version`.
        let (sv, seq) = self.super_version();
        self.get_at(&sv, seq, key)
    }

    /// Reads `key` from `sv` as of `seq`. Either `sv` was loaded before
    /// `seq` (see [`crate::super_version`]), or `seq` belongs to a registered
    /// snapshot (see [`crate::snapshot`]).
    pub(crate) fn get_at(
        &self,
        sv: &SuperVersion,
        seq: SeqNo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        add(&self.counters.gets, 1);
        for mem in std::iter::once(&sv.mem).chain(&sv.imms) {
            match mem.get(key, seq) {
                Lookup::Found(v) => return Ok(Some(v)),
                Lookup::Deleted => return Ok(None),
                Lookup::NotFound => {}
            }
        }
        let target = LookupKey::new(key, seq);
        // L0 files overlap, so try each, newest first. A deeper level has at
        // most one file that can hold the key, and holds older data than the
        // levels above it.
        let version = &sv.version;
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
            // `Some(None)` is a tombstone for `key`: stop searching.
            let found = table.seek_entry_with(target.as_bytes(), |k, v| {
                let parsed = ParsedInternalKey::parse(k)
                    .ok_or_else(|| Error::corruption("malformed key in table"))?;
                if parsed.user_key != key {
                    return Ok::<_, Error>(None);
                }
                Ok(Some(match parsed.kind {
                    ValueKind::Put => Some(v.to_vec()),
                    ValueKind::Delete => None,
                    // `sv` holds `version`, which keeps the blob file
                    // live: see "Guards and file deletion" in
                    // `super_version`.
                    ValueKind::BlobIndex => {
                        add(&self.counters.blob_reads, 1);
                        Some(self.blobs.read(version, v, key)?)
                    }
                }))
            })?;
            if let Some(found) = found.transpose()?.flatten() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// The sequence number of the newest version of `key` in `sv`, a
    /// tombstone included, or `None` if `sv` holds no version of it. Unlike
    /// [`DbInner::get_at`] this is not bounded by the visible sequence number.
    ///
    /// `None` does not prove the key was never written: compaction drops a
    /// tombstone once no snapshot needs it.
    pub(crate) fn newest_seq(&self, sv: &SuperVersion, key: &[u8]) -> Result<Option<SeqNo>> {
        for mem in std::iter::once(&sv.mem).chain(&sv.imms) {
            if let Some((seq, _)) = mem.latest(key) {
                return Ok(Some(seq));
            }
        }
        let target = LookupKey::new(key, SeqNo::MAX);
        // Same order as `get_at`: every source is newer than the ones after
        // it, so the first that holds the key holds its newest version.
        let version = &sv.version;
        let level0 = version.files[0].iter().rev();
        let deeper =
            version.files.iter().skip(1).filter_map(|level| {
                level.get(level.partition_point(|f| f.largest.user_key() < key))
            });
        for f in level0.chain(deeper) {
            if key < f.smallest.user_key() || key > f.largest.user_key() {
                continue;
            }
            let table = self.tables.get(f.number)?;
            if !table.may_contain(key) {
                continue;
            }
            let found = table.seek_entry_with(target.as_bytes(), |k, _| {
                let parsed = ParsedInternalKey::parse(k)
                    .ok_or_else(|| Error::corruption("malformed key in table"))?;
                Ok::<_, Error>((parsed.user_key == key).then_some(parsed.seqno))
            })?;
            if let Some(seq) = found.transpose()?.flatten() {
                return Ok(Some(seq));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
#[path = "newest_seq_tests.rs"]
mod newest_seq_tests;

fn micros_since(start: Instant) -> u64 {
    start.elapsed().as_micros() as u64
}

/// Most bytes of batches committed as one group (LevelDB's limit).
const MAX_GROUP_BYTES: usize = 1 << 20;
/// A group led by a batch this small grows by at most this much.
const SMALL_GROUP_SLACK: usize = 128 << 10;

/// A write group hands its followers their own memtable inserts only if their
/// accepted batches add up to at least this many encoded bytes; below it the
/// leader inserts the whole group.
///
/// Handing out an insert costs a thread wake-up and makes the leader wait on a
/// latch, which is more than a small insert takes. With 100 B values and 2 to
/// 8 writers, leader-only inserts were 19-34% faster, and the leader spent
/// 17-27% of the run waiting for followers
/// (`bench-results/2026-12-16-windows-nvme-phase5-diagnosis.md`). Large batches
/// were not measured there: 32 KiB is a starting point, not a measured
/// crossover.
pub(crate) const CONCURRENT_INSERT_MIN_BYTES: usize = 32 << 10;

/// Orders durabilities by the guarantee they give, for the join rule.
fn strength(d: Durability) -> u8 {
    match d {
        Durability::None => 0,
        Durability::Buffered => 1,
        Durability::Sync => 2,
    }
}

/// Where a queued writer stands.
#[derive(Debug)]
enum Slot {
    Waiting,
    /// At the front of the queue: commit a group.
    Leader,
    /// The group's WAL write succeeded: insert this writer's batch, then
    /// keep waiting for `Done`.
    Insert(InsertTask),
    /// Committed (or failed) by a leader as part of its group.
    Done(Result<()>),
}

/// What [`Writer::wait`] woke up for.
enum Wakeup {
    Leader,
    Insert(InsertTask),
    Done(Result<()>),
}

/// A follower's share of a concurrent group insert.
#[derive(Debug)]
struct InsertTask {
    /// The memtable to insert into; kept alive by this `Arc` whatever the
    /// leader does next.
    mem: Arc<MemTable>,
    /// Sequence number of the follower's first entry.
    first: SeqNo,
    latch: Arc<Latch>,
}

/// Counts the latch down when dropped, so a panicking insert still does.
struct CountDown<'a> {
    latch: &'a Latch,
    ok: bool,
}

impl Drop for CountDown<'_> {
    fn drop(&mut self) {
        self.latch.count_down(self.ok);
    }
}

#[cfg(test)]
thread_local! {
    /// Test hook: the tag of the writes this thread queues from now on; see
    /// [`CommitRecord`].
    pub(crate) static COMMIT_TAG: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Test hook: what became of one member of a committed write group, recorded
/// in `DbInner::commit_log`.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommitRecord {
    /// [`COMMIT_TAG`] of the thread that queued the write.
    pub(crate) tag: u64,
    /// `false` if the conflict check rejected it.
    pub(crate) accepted: bool,
    /// Sequence number of the newest write ordered before this one: the
    /// last published number plus the entries of the members accepted
    /// before it in the group. An accepted write's entries are numbered
    /// from `point + 1`; a checked write was validated against exactly the
    /// writes numbered up to `point`.
    pub(crate) point: u64,
    /// Entries it wrote (0 if rejected).
    pub(crate) len: u64,
}

/// What a transactional write must check before it may commit.
#[derive(Debug)]
struct ConflictCheck {
    /// The transaction's snapshot; registered until the check is over.
    snapshot: SeqNo,
    /// Keys written or read for update, sorted and without duplicates.
    keys: Vec<Vec<u8>>,
}

/// A request in the write queue: a batch, or a flush.
#[derive(Debug)]
struct Writer {
    /// The batch to write, taken by the leader that commits it. `None` from
    /// the start for a flush.
    batch: Mutex<Option<WriteBatch>>,
    is_flush: bool,
    /// Set for a transactional write: it commits only if this passes.
    check: Option<ConflictCheck>,
    size: usize,
    durability: Durability,
    slot: Mutex<Slot>,
    /// Written only with `slot` held: true exactly when `slot` is not
    /// `Waiting`. Lets [`wait`](Writer::wait) spin without the lock; it is
    /// only a hint, the slot itself is always read under the lock.
    posted: AtomicBool,
    wake: Condvar,
    /// Test hook: [`COMMIT_TAG`] when the writer was created.
    #[cfg(test)]
    tag: u64,
}

impl Writer {
    fn new(batch: Option<WriteBatch>, durability: Durability) -> Writer {
        Writer {
            is_flush: batch.is_none(),
            size: batch.as_ref().map_or(0, WriteBatch::approximate_bytes),
            batch: Mutex::new(batch),
            check: None,
            durability,
            slot: Mutex::new(Slot::Waiting),
            posted: AtomicBool::new(false),
            wake: Condvar::new(),
            #[cfg(test)]
            tag: COMMIT_TAG.get(),
        }
    }

    fn checked(batch: WriteBatch, durability: Durability, check: ConflictCheck) -> Writer {
        Writer {
            check: Some(check),
            ..Writer::new(Some(batch), durability)
        }
    }

    fn batch_lock(&self) -> MutexGuard<'_, Option<WriteBatch>> {
        self.batch.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn slot_lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Blocks until this writer has become the leader, has an insert to do
    /// for its leader, or has been committed by its leader.
    ///
    /// A buffered group takes some microseconds, about what it costs to park
    /// and wake a thread, so with `spin` set the writer first polls
    /// `posted` for up to [`SPIN_FOR`] and then yields [`YIELDS`] times
    /// before it parks on the condvar. The spin only decides when to take
    /// the lock: the slot is read under it and the park loop rechecks it, so
    /// the spin cannot lose a wakeup. See [`should_spin`] for when to spin.
    fn wait(&self, spin: bool) -> Wakeup {
        #[cfg(not(loom))]
        if spin {
            self.spin_until_posted();
        }
        #[cfg(loom)]
        let _ = spin;
        let mut slot = self.slot_lock();
        loop {
            let wakeup = match std::mem::replace(&mut *slot, Slot::Waiting) {
                Slot::Waiting => {
                    slot = self.wake.wait(slot).unwrap_or_else(|e| e.into_inner());
                    continue;
                }
                Slot::Leader => Wakeup::Leader,
                Slot::Insert(task) => Wakeup::Insert(task),
                Slot::Done(result) => Wakeup::Done(result),
            };
            self.posted.store(false, Ordering::Relaxed);
            return wakeup;
        }
    }

    /// Returns once `posted` is set or the spin and yield budget is spent.
    #[cfg(not(loom))]
    fn spin_until_posted(&self) {
        let start = Instant::now();
        loop {
            for _ in 0..64 {
                if self.posted.load(Ordering::Acquire) {
                    return;
                }
                std::hint::spin_loop();
            }
            if start.elapsed() >= SPIN_FOR {
                break;
            }
        }
        for _ in 0..YIELDS {
            if self.posted.load(Ordering::Acquire) {
                return;
            }
            std::thread::yield_now();
        }
    }

    fn set(&self, state: Slot) {
        {
            let mut slot = self.slot_lock();
            *slot = state;
            self.posted.store(true, Ordering::Release);
        }
        self.wake.notify_one();
    }
}

/// How long a follower polls before it yields; see [`Writer::wait`]. About
/// one buffered group, so a synced group costs a waiter little extra CPU.
#[cfg(not(loom))]
const SPIN_FOR: Duration = Duration::from_micros(20);

/// How many times a follower yields after spinning, before it parks.
#[cfg(not(loom))]
const YIELDS: u32 = 8;

/// Whether a writer queued at 1-based position `pos` should spin in
/// [`Writer::wait`]. Not for synced writes (their group waits milliseconds
/// on the disk), and not when the spinners would outnumber the cores, which
/// covers a single-core machine: a spinner there would only delay the
/// leader it waits for.
fn should_spin(durability: Durability, pos: usize) -> bool {
    static CORES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let cores = *CORES.get_or_init(|| {
        std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
    });
    durability != Durability::Sync && pos <= cores
}

/// A leader's group: the first `members.len()` writers in the queue, the
/// leader first. Dropping it, on success, error or panic alike, removes the
/// group from the queue, gives every follower the result and makes the next
/// writer the leader, so leadership is never lost.
struct Group<'a> {
    db: &'a DbInner,
    members: Vec<Arc<Writer>>,
    /// Set once followers were handed inserts of their own.
    latch: Option<Arc<Latch>>,
    /// Outcome of each member's conflict check, by position: `Some` holds
    /// the error of a rejected member, which gets it instead of `result`.
    /// Shorter than `members` (empty without checks); missing means accepted.
    rejected: Vec<Option<Error>>,
    /// `None` until the commit returns; still `None` here means it panicked.
    result: Option<Result<()>>,
}

impl Drop for Group<'_> {
    fn drop(&mut self) {
        // If the leader panicked while followers were inserting, let them
        // finish before anyone else can lead (and switch the memtable). On
        // the normal path the latch is already at zero.
        if let Some(latch) = &self.latch {
            latch.wait();
        }
        let result = self.result.take().unwrap_or_else(|| {
            // The panic may have left part of the group in the WAL or the
            // memtable, so refuse further writes as after a WAL error. The
            // `log` and `state` locks were released while unwinding out of
            // the commit.
            let e = Error::from(std::io::Error::other("a write group leader panicked"));
            let mut st = self.db.lock_state();
            self.db.set_bg_error(&mut st, e);
            Err(st.bg_error.clone().expect("just set"))
        });
        let next = {
            let mut q = self.db.lock_queue();
            for m in &self.members {
                let front = q.pop_front();
                debug_assert!(front.is_some_and(|f| Arc::ptr_eq(&f, m)));
            }
            q.front().cloned()
        };
        // Only this leader can reach these writers: followers wait for
        // `Done` and the new front for `Leader`, and nobody else pops.
        for (i, m) in self.members.iter().enumerate().skip(1) {
            // A rejected member's own error stands even if the leader
            // panicked: nothing of it was written.
            let own = match self.rejected.get(i) {
                Some(Some(e)) => Err(e.clone()),
                _ => result.clone(),
            };
            m.set(Slot::Done(own));
        }
        if let Some(next) = next {
            next.set(Slot::Leader);
        }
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

/// The user key a batch entry writes.
fn entry_key<'a>(entry: &BatchEntry<'a>) -> &'a [u8] {
    match *entry {
        BatchEntry::Put { key, .. } | BatchEntry::Delete { key } => key,
    }
}

/// Inserts a batch's entries; returns the last sequence number used.
fn apply_to_memtable(mem: &MemTable, batch: &WriteBatch) -> Result<SeqNo> {
    apply_entries(mem, batch.sequence(), batch.iter())
}

/// Inserts `entries`, numbered from `first`; returns the last number used.
fn apply_entries<'a>(
    mem: &MemTable,
    first: SeqNo,
    entries: impl Iterator<Item = BatchEntry<'a>>,
) -> Result<SeqNo> {
    let first = first.get();
    let mut last = SeqNo::ZERO;
    for (i, entry) in entries.enumerate() {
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

/// The files one flush wrote.
#[derive(Debug)]
struct Flushed {
    table: FileMetaData,
    /// The blob file that the table's value pointers reference, if any
    /// value was large enough to be separated.
    blob: Option<BlobFileMetaData>,
}

impl Flushed {
    /// Bytes written by the flush.
    fn add_to(&self, counters: &Counters) {
        add(&counters.levels[0].bytes_written, self.table.file_size);
        if let Some(b) = &self.blob {
            add(&counters.blob_bytes_written, b.file_size);
        }
    }

    /// Adds both files to `edit`; one record makes them live together.
    fn add_to_edit(&self, edit: &mut VersionEdit) {
        edit.new_blob_files.extend(self.blob);
        edit.new_files.push((0, self.table.clone()));
    }
}

/// Whether a flush moves `value` into a blob file. Values whose length does
/// not fit the blob format's `u32` stay inline.
pub(crate) fn separates(opts: &Options, key: &[u8], value: &[u8]) -> bool {
    opts.blob_value_threshold
        .is_some_and(|t| value.len() >= t && u32::try_from(value.len()).is_ok())
        && u32::try_from(key.len()).is_ok()
}

/// Writes `mem` to table `number` and returns its metadata. Values that
/// reach `opts.blob_value_threshold` go to blob file `blob_number`, which
/// must then be `Some`, and the table holds pointers to them; the blob file
/// is created only if some value is separated. Both files are synced, the
/// blob file first; their directory entries are not.
///
/// Invariant: flush never deduplicates. Every entry of `mem` is written,
/// including older versions and tombstones; which versions can be discarded
/// is decided only by compaction, which knows the oldest sequence number
/// still being read.
fn write_level0_table(
    fs: &dyn FileSystem,
    dir: &Path,
    opts: &Options,
    mem: &Arc<MemTable>,
    number: u64,
    blob_number: Option<u64>,
) -> Result<Flushed> {
    use ferrite_core::iter::InternalIterator;
    use ferrite_core::key::encode_internal_key;

    let path = dir.join(FileKind::Table(number).file_name());
    let blob_path = blob_number.map(|b| dir.join(FileKind::Blob(b).file_name()));
    let build = || -> Result<Flushed> {
        let table_opts = TableOptions {
            block_size: opts.block_size,
            bloom_bits_per_key: opts.bloom_bits_per_key,
            compression: opts.compression,
            ..TableOptions::default()
        };
        let mut builder = TableBuilder::new(fs.create(&path)?, table_opts);
        let mut blob: Option<BlobFileBuilder> = None;
        let (mut key, mut pointer) = (Vec::new(), Vec::new());
        let mut it = mem.iter();
        it.seek_to_first();
        while it.valid() {
            // With separation off, entries are copied without being parsed.
            let large = match (blob_number, &blob_path) {
                (Some(blob_number), Some(blob_path)) => {
                    let parsed = ParsedInternalKey::parse(it.key())
                        .ok_or_else(|| Error::corruption("malformed key in memtable"))?;
                    (parsed.kind == ValueKind::Put && separates(opts, parsed.user_key, it.value()))
                        .then_some((parsed, blob_number, blob_path))
                }
                _ => None,
            };
            match large {
                Some((parsed, blob_number, blob_path)) => {
                    let b = match &mut blob {
                        Some(b) => b,
                        None => blob.insert(BlobFileBuilder::new(
                            fs.create(blob_path)?,
                            blob_number,
                            opts.compression,
                        )?),
                    };
                    pointer.clear();
                    b.add(parsed.user_key, it.value())?.encode_to(&mut pointer);
                    key.clear();
                    encode_internal_key(
                        &mut key,
                        parsed.user_key,
                        parsed.seqno,
                        ValueKind::BlobIndex,
                    );
                    builder.add(&key, &pointer)?;
                }
                None => builder.add(it.key(), it.value())?,
            }
            it.next();
        }
        // The blob file is synced first, so a pointer never names bytes
        // that are not durable once the table is.
        let blob = blob
            .map(|b| -> Result<BlobFileMetaData> {
                let props = b.finish()?;
                Ok(BlobFileMetaData {
                    number: blob_number.expect("a blob file has a number"),
                    file_size: props.file_size,
                    record_count: props.record_count,
                    value_bytes: props.value_bytes,
                })
            })
            .transpose()?;
        let refs = blob.iter().map(|b| b.number).collect();
        let table = compaction::finish(number, builder, refs)?;
        Ok(Flushed { table, blob })
    };
    build().inspect_err(|_| {
        let _ = fs.remove_file(&path);
        if let Some(blob_path) = &blob_path {
            let _ = fs.remove_file(blob_path);
        }
    })
}

#[cfg(all(test, not(loom)))]
mod writer_wait_tests {
    use super::*;

    /// A slot set while the waiter spins, and one set long after the spin
    /// budget (so the waiter has parked), both wake it, and `posted` is
    /// cleared after each so the next wait does not return early.
    #[test]
    fn spinning_and_parked_waiters_both_wake() {
        for delay_ms in [0, 50] {
            let w = Arc::new(Writer::new(None, Durability::Buffered));
            let (took, taken) = std::sync::mpsc::channel();
            let setter = {
                let w = Arc::clone(&w);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(delay_ms));
                    w.set(Slot::Leader);
                    taken.recv().unwrap();
                    std::thread::sleep(Duration::from_millis(delay_ms));
                    w.set(Slot::Done(Ok(())));
                })
            };
            assert!(matches!(w.wait(true), Wakeup::Leader));
            took.send(()).unwrap();
            assert!(matches!(w.wait(true), Wakeup::Done(Ok(()))));
            assert!(!w.posted.load(Ordering::Relaxed));
            setter.join().unwrap();
        }
    }
}
