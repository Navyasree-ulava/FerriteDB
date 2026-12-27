# FerriteDB architecture

FerriteDB is an embedded, ordered key-value store built on a log-structured
merge tree (LSM-tree). This document describes the target design; the
[roadmap](ROADMAP.md) says which parts exist today.

Why an LSM-tree rather than a B-tree: see [ADR 0001](adr/0001-lsm-core.md).

## Overview

```
        put / delete / write(batch)                  get / scan
                    │                                    │
           ┌────────▼────────┐                  ┌────────▼─────────┐
           │  write queue    │                  │  SuperVersion    │  Arc swapped atomically;
           │  (group commit) │                  │  {mem, imms, v}  │  readers never block writers
           └────────┬────────┘                  └────────┬─────────┘
          1. WAL append (+fsync)                 merge iterator, newest first:
          2. memtable insert                       memtable → immutables → L0 → L1 … L6
           ┌────────▼────────┐                           │
           │    memtable     │  arena skiplist  ┌────────▼─────────┐
           └────────┬────────┘                  │  table reader    │ bloom → index → cache → disk
              full: freeze                      └──────────────────┘
           ┌────────▼────────┐
           │ immutable memtables │── flush (bg) ──► L0 SSTables
           └─────────────────┘                        │
                                         ┌────────────▼────────────┐
                                         │ leveled compaction (bg) │
                                         └────────────┬────────────┘
                                      MANIFEST (version edits) + CURRENT
```

## Data model and keys

* Keys and values are arbitrary byte strings; keys sort bytewise.
* Every write gets a 56-bit **sequence number**. Stored entries are keyed by
  an **internal key** (`user_key ‖ fixed64(seqno << 8 | kind)`), ordered by
  user key ascending, then sequence number descending
  (`ferrite-core/src/key.rs`).
* A delete writes a **tombstone** (`kind = Delete`). It is removed only by a
  compaction into the bottom level, once no snapshot can still see what it
  hides.

## MVCC and snapshots

A snapshot is a sequence number. A read at snapshot `s` ignores entries with
`seqno > s` and returns the first remaining version of the key. Because
versions are just differently-keyed entries, MVCC needs no version chains and
no separate undo store. The cost is that compaction must keep every version
some live snapshot can see; the engine tracks the oldest live snapshot to
bound this.

`Db::snapshot()` returns a `Snapshot<'db>` (it borrows the `Db`, so it
cannot outlive it) with `get`, `scan` and `sequence`. Cloning registers
another snapshot at the same number, dropping releases it, and `Stats`
reports `live_snapshots` and `oldest_snapshot`. Live snapshots are kept in a
`SnapshotList` (`ferrite-lsm/src/snapshot.rs`), a mutex around a map from
sequence number to count:

* Taking a snapshot locks the list, loads the visible sequence number
  **while holding the lock**, registers it and unlocks.
* Right after picking a compaction, still under `state`, the compaction
  thread locks the list and computes `min(oldest snapshot, visible number)`,
  loading the visible number under the same lock. The merge keeps every
  version newer than that and the newest one at or below it.

Either the snapshot registered first and the compaction sees it, or the
compaction loaded `V` first and the snapshot's later load, ordered after it
by the lock, returns a number `s >= V`; the newest version at or below `s` is
then newer than `V` (kept) or the newest at or below `V` (kept). Loading the
number before taking the lock would let a compaction slip in between and
discard the snapshot's version; a loom model and a `should_panic` control
check both orders. The list lock is a leaf (order: `state`, then the list);
taking or dropping a snapshot never takes `state`.

A read at a snapshot fixes its sequence number first and loads the
SuperVersion at each read, the reverse of the order an ordinary read needs.
That is safe only because the number is registered. A scan iterator holds its
own SuperVersion (immutable memtables and files that stay on disk while it is
held), so it stays correct after its `Snapshot` is dropped.

Atomic multi-key writes (`WriteBatch`) take a contiguous range of sequence
numbers and are published together, by advancing the visible sequence number
once the whole batch is in the memtable. Optimistic transactions build on
this: read at a snapshot, then validate at commit that no key written, or read
with `get_for_update`, was written by anyone after the snapshot (first
committer wins; see [Conflict validation](#conflict-validation)).

Isolation is snapshot isolation, which is weaker than serializability. Write
skew is possible unless the keys a decision depends on are read with
`get_for_update`. `get_for_update` does not prevent phantoms: a key another
transaction inserts into a range that a `scan` read is not detected.

## Write path

1. The caller's batch joins the **write queue**. The writer at the head
   becomes the leader and gathers the batches queued behind it (group
   commit): up to 1 MiB, or only 128 KiB more than its own batch if that is
   small. As in LevelDB, a writer asking for stronger durability than the
   leader ends the group (it leads the next one); weaker writers join, so a
   `Durability::None` write in a logged group is logged too.
2. The leader merges the group into one batch with contiguous sequence
   numbers and appends it to the **WAL** as one ordinary record (the format
   is unchanged), then issues one `fsync` (`Sync`) or flush (`Buffered`).
3. The leader inserts the merged batch into the active **memtable**.
4. The visible sequence number advances, the leader hands every member the
   result and wakes the writer now at the head. A WAL error fails the whole
   group and stops all later writes.

### Conflict validation

A transactional write (`Db::write_checked`, crate-private; the public
`Transaction` builds on it) is a queue entry like any other, carrying a
conflict check: its snapshot's sequence number and the sorted, deduplicated
keys it writes or read for update. It joins groups with plain writes.

After making room and before numbering the group, the leader, holding `log`,
walks the members in queue order and keeps the set of user keys written by
the members it has **accepted** so far (plain or transactional). A checked
member is rejected with `Error::Conflict` if one of its keys is in that set
or its newest version, tombstones included (`DbInner::newest_seq`), is newer
than the snapshot. Holding `log` makes this exact: every earlier group is
already published or failed (a debug assertion checks that the visible
number equals the last assigned one), and no other write can commit until
the group is done. Plain writes are never rejected, and a plain write later
in the group than a transaction does not conflict with it: it commits after
the transaction.

Rejected members are left out of everything after validation: the merged
WAL record, the group's durability, sequence numbering and the concurrent
insert hand-out. A rejected leader inserts nothing but still leads; a group
whose members are all rejected (or accepted with empty batches, a
transaction that only read for update) writes no record and uses no
sequence number. Rejected members get their own `Conflict`, even if the
leader later panics; accepted members get the group's result. A read error
during validation rejects only that member and does not set the background
error. When no member has a check, validation is one scan of the members:
no set, no key copies.

The snapshot must stay registered until validation is over: compaction
keeps the newest version of a key if it is newer than the oldest snapshot,
so a tombstone written after the snapshot survives even at the bottom
level, but only while the snapshot is registered. `write_checked` takes the
`Snapshot` by reference, so it cannot be dropped before the call returns,
and the call returns only after the leader has validated it.

When the memtable exceeds `write_buffer_size`, the next leader **switches**
it before writing its group: the memtable becomes immutable and a new
memtable and WAL segment are started. The switch (between groups, under the
WAL lock) first syncs the old WAL if it holds unsynced `Buffered` records,
then creates the new WAL and syncs the directory, so a new WAL's name is
durable before any write in it is acknowledged and a later WAL can never
survive a crash that loses an earlier one's acknowledged records. A
background thread then flushes the immutable memtable to an L0 SSTable. At
most `max_write_buffer_number` memtables (default 2: the active one and one
being flushed) exist; a leader that needs another waits for a flush, which
bounds memory.

**Write stalls** keep writers from outrunning compaction as well. Before
writing its group, the leader makes room, as in LevelDB:

1. If a background error is set, the group fails.
2. If L0 has `level0_slowdown_writes_trigger` files (default 20), the leader
   sleeps 1 ms, at most once per group and without the state lock.
3. If the memtable has room, the group proceeds, whatever the size of L0.
4. If `max_write_buffer_number` memtables exist, or L0 has
   `level0_stop_writes_trigger` files (default 36), the leader waits for a
   flush or compaction to finish and starts over.
5. Otherwise it switches the memtable.

`Db::flush` skips the slowdown and the L0 stop and waits only for room for
another memtable, so explicit flushes can take L0 past the stop trigger. (A
flush is a queue entry, so one that arrives behind a stopped write still
waits for that write.) `Stats` counts `slowdowns`, `stops` and the time spent
in both as `stall_micros`. Phase 5 replaces abrupt stalls with smooth rate
limiting to protect p99 write latency.

`Db::flush` switches a non-empty memtable through the write queue and waits
until it and every older immutable memtable are in L0 and the MANIFEST. It
does **not** wait for the compactions that may follow (until Phase 3 it did,
because compaction ran inline); `Db::wait_for_compactions` waits until no
flush or compaction is pending or running.

### WAL format

The LevelDB record format: 32 KiB blocks, records split into fragments that
never cross a block boundary, each fragment carrying a masked CRC32C, a
length and a type (`Full`/`First`/`Middle`/`Last`). A torn write damages at
most the tail of one block. `RecoveryMode` decides whether a damaged tail is
tolerated (default), any damage is fatal, or damage is skipped (salvage).

## Read path

`get(key)` checks, newest to oldest, until it finds the key:

1. active memtable, then immutable memtables;
2. every L0 table whose key range covers the key (L0 tables can overlap);
3. at most one table per level L1-L6 (non-overlapping within a level),
   found by binary search on table boundaries.

For each SSTable: the **bloom filter** rules out most tables that do not hold
the key; otherwise the **index block** locates the data block, which comes
from the **block cache** or disk.

Scans build a **merging iterator** over the same sources, hiding shadowed
versions and tombstones.

Readers take no locks on the hot path. The set of memtables and the current
`Version` (list of live SSTables per level) are bundled in a reference-counted
`SuperVersion`, swapped atomically whenever a flush or compaction finishes. A
reader clones the `Arc` once and works from that consistent view.

## SSTable format

```
[data block]* [filter block] [metaindex block] [index block] [footer]
```

* **Data blocks** (~4 KiB): entries with shared-prefix compression; a restart
  point (full key) every 16 entries enables binary search inside the block.
* **Filter block**: bloom filter over user keys, ~10 bits/key (~1% false
  positives). Partitioned filters for very large tables come in Phase 5.
* **Index block**: a separator key per data block mapping to its
  `BlockHandle` (offset, size).
* **Footer**: handles of the metaindex and index blocks, format version,
  magic `FERRITE1`.
* Each block ends with a compression byte (0 = raw, 1 = LZ4) and a masked
  CRC32C over the stored bytes plus that byte.

**Compression** (`Options::compression`, off by default) applies to data blocks
only; index, metaindex and filter blocks are always raw. An LZ4 block is stored
as its decompressed length (`u32`, little endian) followed by one raw LZ4
block. The choice is per block: one that does not shrink by at least 12.5%, or
is larger than 64 MiB, is stored raw. A reader checks the length against both
that limit and LZ4's maximum expansion ratio before allocating, so a damaged
block is a corruption error even if its checksum matches. The block cache holds
decompressed blocks and is charged their decompressed size.

Tables with and without compression can coexist in one database, and the format
version is unchanged: newer builds read older tables. The reverse does not hold
for LZ4. A build from before LZ4 support reports corruption on the first
compressed block it reads, so it cannot use a database containing LZ4 tables.

## Compaction

**Leveled compaction**: L0 holds freshly flushed, overlapping tables. Each
level Ln (n ≥ 1) is a sorted run of non-overlapping tables with a size target
10× the previous level. When a level exceeds its target, a table is merged
into the overlapping tables of the next level.

A merge is given the oldest sequence number that may still be read: the
oldest live snapshot, or the visible number if that is older, computed right
after the pick (see [MVCC and snapshots](#mvcc-and-snapshots)). It keeps every version
newer than that and the newest version at or below it; a tombstone that would
be that newest version is dropped once no deeper level can hold what it hides.
All versions of a key go to the same output file, so a key with many retained
versions can push a file past the target size, and even past its level's
limit. That cannot make compaction spin: every compaction moves its inputs
one level down and the bottom level is never picked, so with no new writes
the work runs out, and `wait_for_compactions` returns (a test holds a
snapshot under 1,000 overwrites of one key). Files replaced by a
compaction stay on disk until no reader holds a version that lists them.

`Db::stats` reports bytes written and compacted per level, because cutting
write amplification is one of the target wins (see [ROADMAP](ROADMAP.md#target-workloads)).

Planned: tiered/universal compaction for write-heavy loads.

## Key-value separation

Off by default; `Options::blob_value_threshold` turns it on. The full design
is in [KV-SEPARATION.md](KV-SEPARATION.md). In short:

* A flush writes each value at or above the threshold to a **blob file**
  (`.blob`) and stores a pointer in the table. The WAL and memtables are
  unchanged. The blob file and the table that references it become live in
  one MANIFEST record, after both are synced.
* Reads follow the pointer through a cache of open blob files. A scan does
  one random read per separated value.
* Every table's metadata lists the blob files it references. A blob file is
  live while a table in any reachable version lists it, and is deleted by
  ordinary obsolete-file cleanup after that.
* Compactions copy pointers, except into the oldest blob files, whose live
  values they rewrite (garbage collection). A file with too much garbage can
  force a compaction of a table above the bottom level.
* With the option off again, compactions put the values they read back into
  the tables, including compactions that would otherwise be trivial moves.

Limits: there is no manual compaction and the bottom level is never picked,
so a blob file referenced only from bottom-level tables is neither garbage
collected nor drained until a compaction from the level above happens to
overlap those tables. That can be never. Such space is not reclaimed, and a
database in this state stays in the blob format even with the option off.

## Manifest and recovery

The **MANIFEST** is a log of `VersionEdit`s (tables added/removed per level,
blob files added/removed, next file number, last sequence number, log number).
`CURRENT` names the live MANIFEST and is replaced with write-to-temp, fsync,
rename, fsync-directory.

A database that holds blob files has a feature bit set in its MANIFEST, and
builds from before blob support refuse to open it (they report the MANIFEST
as corrupt, without changing any file). The edit that removes the last blob
file clears the bit. The MANIFEST in use still contains the older records, so
an older build can open the database only after this build has opened it once
more and written a fresh MANIFEST.

A failed append or sync of the MANIFEST is final until the database is
reopened. The record may be half written, and another one after it would make
the MANIFEST unreadable, or it may be whole, and the next open then applies an
edit whose files must not have been deleted.

Recovery on open:

1. Read `CURRENT`, replay the MANIFEST into a `Version`.
2. Replay every WAL segment at or after the recorded log number into a fresh
   memtable, honoring `RecoveryMode`.
3. Flush the recovered memtable, write a new MANIFEST, delete obsolete files
   (only files FerriteDB recognizes, via `ferrite-lsm/src/filename.rs`).

The durability contract every step relies on is spelled out in
`ferrite-core/src/fs.rs`: data counts as durable only after `sync`, and a
file name only after `sync_dir` on its directory. `MemFs` simulates a power
loss under exactly those rules, which is how recovery is tested.

### Repair

`repair` (and `ferrite-tools repair`) salvages a database that no longer
opens, for example after its MANIFEST was lost. It writes a **new** database
and leaves the damaged one as it is.

It does not rebuild a MANIFEST over the old tables. L0 is searched newest file
first, and without the old MANIFEST a file's level is unknown: a compaction
output has a higher number than a table holding newer data, so listing every
table in L0 could return old values. Instead all tables and logs are merged by
internal key, the highest sequence number of each user key wins, and live
values are written through the normal write path. Logs are read whether or not
they were already flushed, which is safe for the same reason.

Limits: a deletion that compaction had already dropped cannot be known, so an
obsolete table still on disk can bring its key back; the values are stored as
the new database's options say, not as the old files held them; and every
table is open at once, with its index in memory.

## Concurrency model

| Component | Readers | Writers |
|---|---|---|
| memtable skiplist | lock-free (`Acquire` loads) | CAS-linked inserts |
| SuperVersion | atomic load (`arc-swap`), no lock | installed under the state lock |
| write queue | n/a | short leaf mutex, never held during I/O |
| WAL (`log` lock) | n/a | one leader per write group |
| memtables, versions, pending outputs (`state` lock) | n/a | leader at a switch; background threads, released during I/O |
| block cache | sharded locks | sharded locks |
| snapshot list | n/a | leaf mutex: taking or dropping a snapshot; compaction after a pick |
| flush / compaction | n/a | one `ferrite-flush` and one `ferrite-compact` thread |

A **SuperVersion** is what a read needs: the active memtable, the immutable
memtables and the current version (table files). It lives in an `ArcSwap`,
next to the visible sequence number in an `AtomicU64`; reads take no lock.
The rule that replaces the old `RwLock`: a reader loads the SuperVersion
first and the sequence number second (`Acquire`), and writers install a
SuperVersion only after every entry in its immutable parts is visible
(memtable insert, then a `Release` store of the sequence number, then the
swap). Loading in the reverse order can miss a key entirely, because
compaction discards versions that no read at or after the then-visible number
can see. Point reads use an
`arc-swap` guard, which avoids touching the reference count; scans hold an
owned `Arc`. Why guards are safe with `Weak`-based obsolete-file tracking,
and the loom models of the protocol (including a negative control with the
order reversed), are in `ferrite-lsm/src/super_version.rs`.

Writers meet in the **write queue** (a `Mutex<VecDeque>` of waiters, each
with its own condition variable). Only the leader, the writer at the head,
takes the WAL (`log`) lock, and it never holds the queue lock at the same
time: it gathers its group under the queue lock, commits under the `log`
lock (taking `state` only briefly, to check the background error and the
memtable), then pops the group under the queue lock again. Only a leader pops,
and it marks the new head as leader in the same step, so there is always
exactly one. A drop guard performs the pop-and-hand-off on every exit,
including a panic (which also sets the background error, since part of the
group may be in the WAL). `Db::flush` is a queue entry too, so it runs
between groups.

With `Options::concurrent_memtable_writes` (on by default), a group of more
than one writer **inserts into the memtable in parallel** if its accepted
followers' batches total at least 32 KiB (`CONCURRENT_INSERT_MIN_BYTES`).
Below that, the wake-ups and the leader's wait cost more than the inserts:
with 100 B values, parallel inserts were measurably slower at every thread
count above one (`bench-results/2026-12-16-windows-nvme-phase5-diagnosis.md`).
The threshold itself is a starting value. For a parallel group, after the single
WAL write the leader hands each follower an `Arc` to the memtable and the
sequence number of its first entry (contiguous, in queue order, matching the
merged WAL record), inserts its own batch, and waits on a count-down latch.
Only when every follower has counted down does it store the group's last
sequence number (`Release`); memtables are switched only between groups, so
the memtable is never switched while a follower is still inserting, and a reader
never sees the visible number cover an entry that is not yet in the
memtable. The latch's `Release` decrement and the leader's `Acquire` wait
carry the followers' inserts to the publish; `ferrite-lsm/src/latch.rs` has
loom models of this, with a negative control that publishes without waiting.
A follower that panics counts down through a drop guard and marks the latch
failed: the leader then sets the background error and publishes nothing, so
the group's entries stay invisible and every later write fails. The group's
drop guard also waits on the latch, so a panicking leader cannot hand on
leadership while its followers are still inserting. Followers return only
after the publish, so every writer reads its own write. With the option off,
below the threshold, or in a group of one, the leader inserts the whole group
itself.

### Background flush and compaction

Two threads, `ferrite-flush` and `ferrite-compact`, do the background work.
They take only the `state` lock and release it for all table I/O.

* **Flush** takes the oldest immutable memtable, reserves a table number,
  writes the table and syncs the directory without the lock, then under it
  appends a `VersionEdit` whose log number is the WAL started when *that*
  memtable was frozen (with several immutable memtables, older WALs are
  obsolete but the next memtable's WAL is not) and whose last sequence is
  the visible one. Flushes are FIFO on one thread, so L0 order is file
  number order. Flush never deduplicates: it writes every entry of the
  memtable, and only compaction discards versions.
* **Compaction** picks under the lock, merges without it and applies under
  it again. Only this thread removes files from a version and a flush only
  adds L0 files, so a picked compaction's inputs stay valid while it runs.
  Output numbers come from a closure that briefly takes the lock.
* **Pending outputs.** A table number goes into `pending_outputs` (under
  `state`) before its file is created and leaves when the edit naming it is
  applied. Obsolete-file cleanup lists the directory under `state`, treats
  as live every file of every version a reader can still reach, the pending
  outputs, the current MANIFEST and the WALs at or after the log number, and
  deletes the rest outside the lock (a file already gone is fine).
* **Errors.** A failed WAL, table or MANIFEST write, or a panic on a
  background thread (caught by a drop guard), sets the background error. It
  wakes every waiter (stalled leaders, `flush`, `wait_for_compactions`),
  stops background work and fails every later write; reads keep working.
* **Shutdown.** Dropping `Db` sets `shutting_down`, wakes both condition
  variables and joins both threads before the `LOCK` file is released. A
  flush in progress finishes; a compaction stops at its next output file or
  within 4096 entries and deletes its partial outputs. The threads hold the
  shared `DbInner`, not the `Db` that owns the lock, and an iterator holds
  only its SuperVersion and the table cache, so an iterator that outlives
  its `Db` does not keep the database locked (but a database reopened
  meanwhile may delete files it still reads).

**Why a stalled leader always wakes.** It tests its condition and starts
waiting under one hold of `state`, and every change that can end the wait
(a flush, a compaction including a trivial move, a background error) is made
under `state` and followed by a notification. There is always a job that can
make that change: a full immutable queue is work for the flush thread, and
options are validated so that the stop trigger is at least the compaction
trigger (and at least 1), so L0 at the stop trigger is work for the compaction
thread. Neither thread needs the `log` lock the leader holds.

A group's memtable insert can fail after its WAL record is written (with
concurrent inserts or without): the leader then sets the background error,
because memory no longer matches the log.

Lock order: the write queue is a leaf; otherwise `log`, then `state`, then
leaf locks (the snapshot list, table cache, block cache shards, the file
system's own). Nothing
takes `log` while holding `state`; a leader waiting for room holds `log` and
waits on `state`'s condition variable, which is safe because the background
threads never take `log`.

## Extensibility toward SQL

The storage engine stays a sorted byte-string map; SQL is a layer above it:

* **Order-preserving key encoding** (Phase 7): tuples of typed values encoded
  so bytewise order equals tuple order, giving table rows
  (`table_id | pk`) and secondary indexes (`index_id | cols | pk`).
* **Keyspaces / column families**: independent trees sharing one WAL, with
  atomic writes across them, for catalog vs. data vs. index separation.
* **Snapshots and optimistic transactions** provide snapshot isolation. That
  is weaker than serializability (write skew is possible), so a SQL layer
  that needs serializable transactions needs more than this.
* A future `ferrite-sql` crate depends only on the `ferritedb` public API.

## Crate map

| Crate | Owns |
|---|---|
| `ferrite-core` | errors, encodings, CRC32C, internal keys, `FileSystem` (`StdFs`, `MemFs`) |
| `ferrite-wal` | WAL format, writer, reader, recovery modes |
| `ferrite-memtable` | arena, skiplist |
| `ferrite-sstable` | block and table builders/readers, bloom filter, footer |
| `ferrite-cache` | sharded S3-FIFO block cache |
| `ferrite-lsm` | file naming, versions, manifest, flush, compaction, iterators |
| `ferritedb` | public API |
| `ferrite-bench` | comparison harness and micro-benchmarks |

Dependencies point downward only: `ferritedb → ferrite-lsm → {wal, memtable,
sstable, cache} → ferrite-core`. Only `ferrite-bench` links other database
engines.

## Known behaviour: a failed write can reappear

A write group is logged before it is applied. If the group fails after its WAL
record was written (a failed sync, or a panic while inserting into the
memtable), every writer in it gets an error and the database refuses further
writes, but the record may still be replayed on the next open. An error from a
write therefore means "not known to be committed", not "known to be absent".
