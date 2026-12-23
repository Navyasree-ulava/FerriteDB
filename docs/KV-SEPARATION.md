# Key-value separation (Phase 5, target T2)

Status: design, approved in outline; steps 1 to 5 are implemented. Values at or above a threshold move out
of the LSM tree into **blob files** at flush time; the tree stores a small
**value pointer** instead. Compaction then moves pointers, not values, which is
where the T2 write-amplification win comes from (WiscKey; RocksDB's integrated
BlobDB is the closest model).

Fixed decisions: separation happens at flush (the WAL and memtable are
unchanged); it is off by default; it is a new on-disk format that older builds
must refuse to open; it must work on Windows and Linux.

## Options

```rust
pub blob_value_threshold: Option<usize>, // None = off (default); Some(n): values >= n bytes
pub blob_gc_age_cutoff: f64,             // 0.1: relocate values in the oldest 10% of blob files
pub blob_gc_force_threshold: f64,        // 0.5: force compaction of the oldest blob file past this garbage ratio
```

`Options::validate` rejects `Some(0)` and ratios outside `0..=1`. A threshold
below ~64 bytes is allowed but almost certainly a loss (see Measurement).

## On-disk format

### Blob file (`000123.blob`)

It shares the file-number counter, so a number still names one file for the
database's lifetime. `FileKind::Blob` is added to `filename.rs`.

```
header : magic "FERBLOB1" (8) | format version u32 = 1
record*: masked crc32c u32 | key_len u32 | stored_len u32 | compression u8 | user key | stored value
footer : record count u64 | value bytes u64 | masked crc32c u32 | magic "FERBLOB1"
```

* Fixed-width integers are little-endian. A record's CRC covers everything in
  the record after itself, so a flipped length is caught before it is used.
  The footer's CRC covers the two counters before it. `value bytes` is the sum
  of `stored_len`, that is, after compression.
* `compression` is 0 (raw) or 1 (LZ4). An LZ4 value uses the SSTable encoding
  (`u32` decompressed length + raw LZ4 block) and the same rules: keep it only
  if it shrinks by 12.5%, never above 64 MiB. `ferrite-sstable`'s
  `compression.rs` helpers become `pub` so they are shared, bounds checks
  included.
* The user key is stored so a read can check the pointer leads to its key.
  Values of 4 GiB or more stay inline (the lengths are `u32`).

**Bounded decoding.** A reader never allocates from an unchecked length.
`file_size` comes from the MANIFEST; a file that is now shorter than that is
rejected first. Before it allocates or reads, the reader checks that the record
lies between the header and the footer (`offset >= 12`,
`offset + size <= file_size - 28`, without overflow) and that
`13 + key length <= size <= 13 + key length + u32::MAX`, using the length of the
key being looked up. The allocation is fallible. After one `read_exact_at` of
`size` bytes, it checks the CRC, then `13 + key_len + stored_len == size`, then
that the key matches, then LZ4's length limit and expansion ratio. A failed
check is `Error::Corruption`, never a panic; I/O and allocation failures are
`Error::Io`.

### Value pointer

`ValueKind::BlobIndex = 2` is added in `ferrite-core/src/key.rs`. The entry's
value is `varint64 file_number | varint64 offset | varint64 size` (at most 30
bytes; `size` is the whole record). `ValueKind::SEEK` must stay the largest
kind, so it becomes `BlobIndex`. That is safe because seek keys are never
stored: index entries are real last keys (`table_builder.rs`). The memtable
never holds `BlobIndex` entries.

### MANIFEST

The new `VersionEdit` tags are:

| Tag | Field | Encoding |
|---|---|---|
| 6 | features | varint bitmask; bit 0 = blob files |
| 7 | new table with blob refs | as tag 5, then `varint n` (n >= 1) and `n` strictly increasing blob file numbers |
| 8 | new blob file | number, file size, record count, value bytes |
| 9 | deleted blob file | number |
| 10 | blob garbage | number, estimated garbage bytes added |

Each table's `FileMetaData` gains `blob_refs: Vec<u64>`, the blob files that
its pointers reference. A table with no refs is still written with tag 5, so a
database with separation off writes byte-identical MANIFESTs. The feature bit
is set in the same edit that adds the first blob file, so it becomes durable
in the same synced record as that file. `install` repeats it in the snapshot
record of every new MANIFEST. A new build refuses an unknown feature bit with
a clear `Error::Unsupported` message, which covers later features too.

**What old builds do (verified, not assumed).** `VersionEdit::decode` returns
`Corruption("malformed version edit")` for any unknown tag
(`version_edit.rs:128`, unchanged since 3268a35). `VersionSet::recover`
propagates it with `?` (`version_set.rs:103`). Recovery mode
`TolerateCorruptedTail` applies only to log framing and CRC errors inside
`LogReader`, not to a record that was read intact but fails to decode. In
`Db::open`, `recover` runs before WAL replay and before obsolete-file deletion
(`db.rs:293` vs `:398`), so an old build fails without touching the files. Its
message says "corruption", which is misleading. That is acceptable, but it is
documented in the README. Two further safeguards: an old build would also
reject the unknown kind 2 when parsing a key (`unpack_trailer`), and it ignores
`.blob` files during cleanup (`FileKind::parse` returns `None`). Commit 2
re-checks this with a frozen copy of the pre-blob codec
(`version_edit::legacy`, test-only): it rejects every record that carries
tags 6-10, including the snapshot of a reopened blob database, and it reads
every record of a database without blobs, whose bytes match its encoder.

## Write path: flush

`flush_oldest` reserves a table number T and, if any value reaches the
threshold, a blob number B. Both go into `pending_outputs`. Then:

1. `write_level0_table` streams the memtable. Large values are appended to B
   (in key order) and their pointers go into T. Small values stay inline. If
   nothing is large, B is never created.
2. Sync B, then sync T, then `sync_dir`.
3. Under `state`: one `log_and_apply` with `{new blob B, new table T with
   refs [B]}` (plus the feature bit the first time). One record makes both
   files live at once.

A crash before step 3 leaves B and T as orphans. The WAL is still live,
because `log_number` has not advanced, so recovery replays it and cleanup
deletes them. A pointer can therefore never name unsynced bytes. `recover`'s
`highest_on_disk` and the "files but no CURRENT" check in `Db::open` must
include `FileKind::Blob`.

## Read paths

* **`get_at`** (`db.rs`): when a table returns `BlobIndex`, decode the pointer
  and read through a new `BlobCache` (open file handles keyed by number, like
  `table_cache.rs`). The SuperVersion guard keeps the version alive, and the
  version keeps B alive (see GC). An unknown kind remains corruption.
* **Iterators** (`db_iter.rs`, `scan.rs`): the value is fetched only for an
  entry the iterator actually returns, never for shadowed versions or
  tombstones. The iterator holds an owned `Arc<SuperVersion>` and an
  `Arc<BlobCache>`.
* **Snapshots** (`snapshot.rs`) need no change: `get` uses `get_at`, `scan`
  holds its SuperVersion. **Transactions** (`txn.rs`) read the same way; commit
  validation (`newest_seq`) reads only keys and sequence numbers, never blobs.
* No readahead in v1, so a scan does one random read per large value.

## Compaction and garbage collection

The merge (`compaction.rs`) copies `BlobIndex` entries through unchanged; the
drop rules already test only for `Delete`. Each output table's `blob_refs` is
the set of file numbers in the pointers it writes. A trivial move carries
`FileMetaData` unchanged, refs included. A dropped pointer adds its `size` to
that blob file's garbage estimate (tag 10).

**Liveness is exact; garbage is only an estimate.** A blob file is live if a
table in any version a reader can reach lists it in `blob_refs`
(`VersionSet::live_files` gains the union of refs), or if it is in
`pending_outputs`. When an edit leaves a blob file unreferenced in the current
version, the same edit records tag 9. `Version::apply` rejects an edit that
deletes a referenced blob file or references an unknown one. The garbage
counter only chooses what to rewrite. If it is wrong, space is wasted, but no
data is lost.

**Reclaiming space:**

1. *Age cutoff:* during any compaction, a pointer into the oldest
   `blob_gc_age_cutoff` fraction of blob files is resolved and rewritten into
   a new blob file owned by the compaction. That file is reserved in
   `pending_outputs`, synced before the edit, and split at
   `target_file_size`.
2. *Forced:* if the oldest blob file's garbage ratio exceeds
   `blob_gc_force_threshold`, `pick` chooses the non-bottom tables that
   reference it.
3. When a file's last reference disappears, ordinary obsolete-file cleanup
   deletes it, after evicting it from `BlobCache`.

**Why this is safe under concurrent readers:**

* *Snapshots:* compaction keeps every version a snapshot can see. Each kept
  pointer either still names its old file, which stays referenced, or names a
  relocated copy with the same key and sequence number.
* *Iterators and in-flight gets:* they hold a version, and that version's
  tables keep their blob files in `live_files`. This uses the same `Weak`
  tracking as tables. The guard argument in `super_version.rs` must be
  re-checked for blobs (Opus).
* *Windows:* Rust's `File::open` shares delete access, so deleting an open
  blob file succeeds; on older NTFS semantics the name lingers "delete
  pending" until the last handle closes. Numbers are never reused, so that is
  harmless, but `delete_files` stops at the first non-`NotFound` error;
  commit 4 makes it continue. Linux unlinks while open.

## Interactions

* **LZ4:** table blocks of pointers are small and compress well. Blob records
  are compressed one at a time with the same rule. Benchmark values are
  incompressible, so they cost one failed compression attempt per value; we
  measure that.
* **Block cache:** blob values are not cached in v1 (the OS page cache serves
  them); data blocks hold more keys each, so the cache covers more keys.

## Turning the option off again

With `None`, flush writes every value inline. Existing pointers keep working,
because blob reading is always compiled in. Compaction then **inlines** every
pointer it reads instead of relocating it. When the current version has no
blob files left, the next edit writes `features = 0`, and the MANIFEST that the
next open writes has no tag 6 or 8. Old builds can open the database from then
on. Limits: the bottom level is never picked for compaction, so pointers there
are inlined only if a compaction from the level above happens to overlap their
table. Draining fully can need a manual full compaction, which the engine does
not have yet. Nothing is forced while the option is off either, so a database
that takes no writes does not drain at all. Reads stay correct in every case.

## Tests

* **Format:** round-trip; every bit flip in a record or footer gives
  `Corruption`; truncation; pointer past EOF; wrong key; LZ4 length bombs.
* **MANIFEST:** round-trip of tags 6-10. Old MANIFESTs still decode. An
  unknown feature bit is refused. `apply` rejects dangling refs.
* **Model:** the existing `BTreeMap` proptest with threshold 8 (a mix of
  inline and blob values), with random flushes, compactions and reopens, with
  the option turned on and off between reopens.
* **Crash (`MemFs`):** `crash()` at every sync point, `DropUnsynced` and
  `TornTail`. Points: blob written but unsynced, blob synced but table not,
  both synced before the edit, edit synced before cleanup, and the same set
  for a GC compaction's new blob file. After reopen, every acknowledged write
  reads back and no `.blob` orphans remain.
* **Concurrency:** snapshot and iterator held across GC and blob deletion
  (`snapshot_tests.rs`, `si_tests.rs` parameterized on the option); the bank
  transaction test with blobs on; a Windows CI test deleting while `StdFs`
  handles are open. **Process kill:** `kill.rs` with `FERRITE_KILL_BLOB=1`.

## Measurement (per `BENCHMARKING.md`; Linux numbers owed before publishing)

* `--ferrite-opt blob_value_threshold=N`, plus a RocksDB BlobDB config
  (`enable_blob_files`, the same `min_blob_size`, blob GC on).
* Value sizes 100 B, 1 KiB, 4 KiB, 16 KiB, 64 KiB × `fillrandom`, `overwrite`,
  `readrandom`, `ycsb-a`, `ycsb-e`, with `--settle` as well.
* Report throughput, p99, write amplification, **space amplification**
  (garbage lags behind GC), RSS, and blob stats (files, bytes, garbage,
  relocated bytes). Builds are run alternately and compared as paired ratios.
* **Expected to get worse, published anyway:** `ycsb-e` and other scans (one
  random read per value), cold `readrandom` (two reads instead of one), small
  values with a low threshold (a 30-byte pointer plus an extra read), and
  space usage under `overwrite`.

## Implementation steps (each leaves `main` working and passes the CLAUDE.md checks)

1. **Blob file format and pointer codec**: new `ferrite-lsm/src/blob_file.rs`;
   `filename.rs` (`FileKind::Blob`); `ferrite-sstable/src/compression.rs` and
   `lib.rs` (make the helpers `pub`); the `FileKind` matches in `db.rs` and
   `version_set.rs`. Not used by the engine yet. **Sonnet.**
2. **MANIFEST and version tracking**: `version_edit.rs` (tags 6-10),
   `version_set.rs` (`blob_refs`, blob set, `apply` checks, `install`
   snapshot, `live_files`), the old-build check. **Opus.**
3. **Separation at flush and blob reads**: `ferrite-core/src/key.rs`
   (`BlobIndex`, `SEEK`), `options.rs`, `db.rs` (flush order, `get_at`,
   cleanup), new `blob_cache.rs`, `db_iter.rs`/`scan.rs`, `compaction.rs`
   (pass pointers through and compute refs; this must land here, or a
   compaction would drop refs), `stats.rs`; model and crash tests. **Opus.**
   As built: a flush reserves the blob number whenever the option is on
   (no pre-scan of the memtable; an unused number is harmless).
   `log_and_apply` itself adds tag 9 for every blob file an edit leaves
   unreferenced, and cleanup deletes `.blob` files that are not live and
   evicts them from `BlobCache`, so fully dead blob files are already
   reclaimed here; step 4 adds the partial-garbage side. Only
   `blob_value_threshold` exists so far; the two GC ratios come with
   step 4. `Stats::blob_reads` counts point lookups, not scans.
4. **Garbage collection**: `compaction.rs` (age cutoff, relocation outputs,
   garbage estimates, forced pick), `db.rs` (`delete_files` keeps going,
   evicts from `BlobCache`), `version_set.rs`, `stats.rs`; GC crash and
   concurrency tests. **Opus.**
   As built: garbage is counted in record bytes (`BlobPointer::size`) for
   pointers a merge drops and for values it relocates, and the ratio is
   garbage over `file_size`. While nothing fails the accounting is exact,
   and the tests check that referenced + garbage = record bytes for every
   live file. The age cutoff rounds down (0.25 of 3 files is none, as in
   RocksDB). A forced pick runs only when no level is over its limit. Its
   candidates are the age-cutoff files, or at least the oldest one, taken
   oldest first; a candidate referenced only from the bottom level is
   skipped. It compacts one table, the shallowest that references the
   file (at L0, all of L0), always relocates that file's values, and is
   never a trivial move. So each forced compaction removes references from
   above the bottom level, and picking stops. Size-picked trivial moves
   still keep their pointers. A relocated value below the *current*
   threshold goes back inline. With the option off, nothing is relocated
   and nothing is forced; step 5 decides what happens then.
   `log_and_apply` drops garbage records for files that it deletes in the
   same edit. `delete_files` tries every file and returns the first error.
   New stats: `blob_garbage_bytes`, `blob_bytes_relocated` and
   `blob_gc_compactions`. `blob_bytes_written` now includes GC output.
   Options `blob_gc_age_cutoff` (0.1, measured: see bench-results) and `blob_gc_force_threshold`
   (0.5; 1 turns forcing off) are validated to `0..=1`.
5. **Turning the option off and public API**: `compaction.rs` (inline when
   off), `version_set.rs` (clear the feature bit), `ferritedb/src/lib.rs`,
   `ferritedb/tests/kill.rs`, `docs/ARCHITECTURE.md`, `docs/TESTING.md`.
   **Sonnet**, with Opus reviewing the feature-bit change.
   As built: while the threshold is `None`, `age_cutoff_files` returns every
   blob file, and `separates` rejects every relocated value, so it goes back
   inline. A size-picked compaction of a table with refs is not a trivial
   move then. Forced picks stay off. `log_and_apply` clears the bit in the
   edit that leaves no blob files (also with the option on; the next blob
   file sets it again), and `recover` clears it for a version without any.
   The kill test takes `FERRITE_KILL_BLOB=1`.
6. **Benchmarks**: `bench/ferrite-bench/src/engines/ferritedb.rs` and
   `rocksdb.rs`, the CLI in `main.rs`, `docs/BENCHMARKING.md`,
   `bench-results/<date>-...md`, `docs/ROADMAP.md`. **Sonnet** for the
   harness; the runs themselves are done serially, with nothing else
   building.

## Open risks

* **Old builds report "corruption", not "unsupported".** Refusal relies on
  `decode` being strict. It has been strict in every build so far, but a
  future Phase 6 `repair` tool must not "fix" an unknown tag by dropping it.
* **The bottom level is never compacted,** so blob files referenced only from
  L6 are never reclaimed or inlined. Space amplification can grow without
  bound on very large or overwrite-heavy datasets until a bottom-level GC pick
  or a manual compaction exists.
* **The guard-versus-`Weak` liveness argument** in `super_version.rs` must
  also cover blob files read after a `get` loads its guard. A mistake here
  causes a rare read of a deleted file, which is a correctness bug, not a
  performance one.
* **Windows delete-pending files** and the early return in `delete_files`
  could leak space; untested on real NTFS today. Garbage estimates can also
  drift (wasted space, never lost data).
* **T2 may not hold.** On Windows, without direct I/O, extra random reads may
  cost more than the saved compaction writes. That has to be measured on
  Linux before we claim anything.
