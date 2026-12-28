# Roadmap

Correctness comes before speed. Every phase ends with passing tests, a
benchmark run against the previous phase's baseline (results committed to
`bench-results/`), and its own commits. Each phase needs explicit approval
before it starts.

## Target workloads

These are hypotheses to confirm or drop. A target that measurement does not
support is reported as such and removed, never quietly re-scoped.

| # | Workload | Competitors | Why we might win |
|---|---|---|---|
| T1 | Random-write ingest, small values (16 B keys, 100 B values), `Sync` and `Buffered` | redb, sled, LMDB | an LSM turns random writes into sequential I/O; copy-on-write B-trees rewrite a root path per commit |
| T2 | Write-heavy workloads with values ≥ 1 KiB | RocksDB (default **and** BlobDB configs) | key-value separation means compaction stops rewriting values |
| T3 | p99/p99.9 write latency under sustained load | RocksDB | rate-limited, prioritized compaction instead of abrupt write stalls |

Workloads where we expect to **lose** are benchmarked and published too:
cold point reads against B-trees, and long range scans.

## Phase 0: scaffold ✅

- [x] Cargo workspace, lint and toolchain configuration
- [x] `ferrite-core`: errors, encodings, CRC32C, internal keys, `FileSystem`
      with `StdFs` and crash-simulating `MemFs` (with tests)
- [x] Crate skeletons with format constants for WAL, SSTable, LSM, cache
- [x] Benchmark harness: BTreeMap/redb/sled/RocksDB adapters, db_bench and
      YCSB workloads, latency/RSS/disk/write-amplification metrics
- [x] CI: fmt, clippy, tests on 3 OSes, MSRV, Miri, docs, cargo-deny
- [x] Architecture, benchmarking, profiling and testing docs

## Phase 1: correct single-writer engine ✅

Done, with a development baseline on Windows
([results](../bench-results/2026-12-08-windows-nvme.md)). A Linux baseline
that meets the publishing rules is still owed.


- WAL writer and reader with all three recovery modes
- Arena skiplist memtable (single writer, concurrent readers)
- SSTable builder and reader: data blocks with restart points, index block,
  footer, checksums (no filter or compression yet)
- MANIFEST, `CURRENT`, `VersionEdit`; flush memtable → L0
- `Db::open/put/get/delete/write/scan`; reopen and recovery
- `LOCK` file to stop two processes opening one database
- Tests: model-based proptests against `BTreeMap`; crash tests on `MemFs`
  at every sync point; corruption tests (bit flips, truncation)
- FerriteDB adapter in the harness, plus fjall and heed/LMDB adapters
- **Benchmark:** first baseline for all workloads (expected to be slow)

## Phase 2: compaction and read path ✅

Done, [compared with Phase 1](../bench-results/2026-12-11-windows-nvme.md) on
Windows. Uniform point reads over data much larger than the block cache did not
improve, which is still to be profiled.

- Leveled compaction with per-level size targets; tombstone GC
- Merging iterators across memtables and levels
- Bloom filters; sharded block cache (S3-FIFO, checked against LRU)
- Per-level write/read/space amplification statistics
- **Benchmark:** readrandom, YCSB B/C against Phase 1

## Phase 3: concurrency ✅

Done, with [thread-scaling results](../bench-results/2026-12-16-windows-nvme-scaling.md) on Windows.
Synced writes scale 3.4x from 1 to 8 threads. Buffered writes do not scale,
which is left for the profile-driven work in Phase 5.

- Group commit in the WAL
- `SuperVersion` published via atomic swap; lock-free reads
- Concurrent memtable inserts; background flush and compaction threads
- Write stalls and backpressure
- Multi-threaded clients in the harness (`--threads`)
- Tests: loom models for the skiplist and SuperVersion; multi-threaded
  linearizability-style stress tests; a process-kill crash loop on real disk
- **Benchmark:** thread scaling 1→N for fill and YCSB A

## Phase 4: MVCC ✅

Done: snapshots, snapshot iterators and optimistic transactions are
implemented, with snapshot-isolation tests under concurrency. No measurable
slowdown when unused; transactions cost about 15% on YCSB F
([results](../bench-results/2026-12-16-windows-nvme-phase4.md)).

- Snapshots pinning a sequence number; compaction respects the oldest one
- Consistent iterators over a snapshot
- Optimistic transactions (snapshot read, validate at commit)
- Tests: snapshot isolation properties under concurrency

## Phase 5: optimization (each change benchmarked against its baseline) ✅

Closed with T2 not met and T3 not claimed. The last change raised the default
write stall thresholds from 8/12 to 20/36 files in L0: faster writes, and reads
held up ([results](../bench-results/2026-12-27-linux-ci-stall-reads.md)).

- Profile-driven allocation and CPU work (flamegraphs committed with results)
- Hardware CRC32C (reads 14% faster); LZ4 block compression, off by default
  (halves the disk use of half-compressible values, costs about 6% of random
  read speed on incompressible ones; [results](../bench-results/README.md))
- Key-value separation (value log + GC) → target T2. Implemented behind
  `Options::blob_value_threshold`, off by default, including garbage
  collection and turning it off again ([design](KV-SEPARATION.md), with the
  known limits). Measured against itself with the option off: at 2 GB of
  16 KiB values writes are 50% faster with 27% less write amplification and
  reads 46% faster, but overwrites are 17% slower because of garbage
  collection work, and scans of 1 KiB values are 39% slower
  ([results](../bench-results/README.md)). **T2 is not met**: against RocksDB
  with BlobDB on Linux, random inserts run at 0.84-0.88x
  ([comparison](../bench-results/2026-12-24-linux-ci-rocksdb.md))
- Compaction rate limiting and prioritization → target T3. Per-interval
  timeline added. A proportional write delay and compacting L0 first were both
  built and measured and dropped (they changed nothing, or made p99 worse): the
  backlog is limited by compaction throughput. Parallel compaction was also
  built, measured and dropped (no gain). T3 is not claimed
  ([design and outcome](WRITE-LATENCY.md))
- Partitioned index and filters for large tables. **Not done**, dropped when the
  phase was closed
- Linux direct I/O and io_uring for compaction and WAL. **Not done**, dropped when
  the phase was closed

## Phase 6: hardening ✅

- cargo-fuzz targets for WAL, SSTable and MANIFEST parsers
- Fault injection in `MemFs` (failed syncs, short writes, ENOSPC)
- `ferrite-tools`: sst-dump, wal-dump, manifest-dump, repair
- Full API documentation and examples

The fault tests found one real bug, fixed in this phase: a failed MANIFEST
write could be followed by another record, leaving a database that would not
open. Repair writes a new database instead of rebuilding the MANIFEST in
place (see `ARCHITECTURE.md`). Fuzzing has only run for a few minutes per
target at a time, in CI.

## Phase 7: SQL foundation

- Order-preserving tuple key encoding
- Keyspaces (column families) sharing one WAL
- Catalog storage; a separate `ferrite-sql` crate on the public API
