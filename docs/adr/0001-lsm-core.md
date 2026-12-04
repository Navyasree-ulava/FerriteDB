# ADR 0001: An LSM-tree as the storage core

* Status: accepted
* Date: 2026-12-04

## Context

FerriteDB must support PUT/GET/DELETE/SCAN with crash safety, serve concurrent
readers and writers, and beat existing embedded engines on workloads we pick
and can measure. The main candidates were:

1. **In-place B+tree** (InnoDB, SQLite): best read latency and space, but
   random-write I/O, page-level WAL with redo/undo, and the most intricate
   crash-safety story (torn pages, double-write buffers).
2. **Copy-on-write B+tree** (LMDB, redb): simple crash safety through
   shadow paging and excellent reads, but every commit rewrites the path from
   leaf to root. Small random writes have high write amplification, and
   syncing each transaction is expensive.
3. **LSM-tree** (LevelDB, RocksDB, fjall): writes are buffered in memory and
   written sequentially in large sorted runs; reads need bloom filters and
   caching to compete; compaction adds background I/O.

## Decision

Build an LSM-tree with leveled compaction, sequence-number MVCC and a
LevelDB-style WAL.

## Rationale

* **Where we can win.** The strongest Rust-native competitors (redb, sled,
  LMDB through heed) are B-tree-like. Write-heavy and random-insert workloads
  are their weak spot and an LSM's strong one. Against RocksDB, which is also
  an LSM, the openings are narrower and have to be proven: key-value
  separation for large values, compaction scheduling for tail latency, and
  lower per-operation overhead.
* **MVCC for free.** Sequence numbers in keys give snapshots without version
  chains, which is also the foundation for transactions and a SQL layer.
* **Simpler crash safety.** Immutable files plus an append-only WAL and
  MANIFEST: recovery is replaying logs, not repairing pages.
* **Incremental path.** A correct, slow LSM (Phase 1) can be optimized one
  measured step at a time: filters, cache, compaction, value separation.

## Consequences

* Read amplification must be managed with bloom filters, a block cache and
  level sizing. Point reads on cold data will likely trail B-trees; we report
  that rather than hide it.
* Space amplification depends on compaction; obsolete versions occupy disk
  until compacted.
* Background compaction competes with foreground I/O and is the main source
  of tail latency. Rate limiting and scheduling are first-class work items.
* Range scans merge several sorted sources and cost more than a B+tree leaf
  walk.
