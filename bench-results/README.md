# Benchmark results

Committed results, one JSON report per line, produced by `ferrite-bench
--json-out`. File naming and the rules a run must follow before it lands
here are in [docs/BENCHMARKING.md](../docs/BENCHMARKING.md#result-files).

* [2026-12-08, Windows, NVMe](2026-12-08-windows-nvme.md): Phase 1
  development baseline (not publishable; see the file for why).
* [2026-12-11, Windows, NVMe](2026-12-11-windows-nvme.md): Phase 2 against
  Phase 1 on the same machine (not publishable).
* [2026-12-16, Windows, NVMe](2026-12-16-windows-nvme-scaling.md): Phase 3 thread scaling, 1 to 8 client
  threads against the other engines (not publishable).
* [2026-12-16, Windows, NVMe](2026-12-16-windows-nvme-phase4.md): Phase 4 against Phase 3, and the cost of
  transactions (not publishable).
* [2026-12-16, Windows, NVMe](2026-12-16-windows-nvme-phase5-diagnosis.md): Phase 5 diagnosis of write scaling and
  uniform reads (not publishable).
* [2026-12-16, Windows, NVMe](2026-12-16-windows-nvme-phase5-small-groups.md): Phase 5, leader-only inserts for small
  write groups, before and after (not publishable).
* [2026-12-23, Windows, NVMe, on battery](2026-12-23-windows-nvme-phase5-ab.md): Phase 5, hardware CRC32C,
  spinning waits and allocation trims, each against `main` (not publishable).
* [2026-12-23, Windows, NVMe](2026-12-23-windows-nvme-large-values.md): blob storage off against on for 100 B to
  64 KiB values on 256 MB of data (not publishable).
* [2026-12-23, Windows, NVMe](2026-12-23-windows-nvme-large-values-2gb.md): blob storage off against on at 2 GB with
  16 KiB values (not publishable).
* [2026-12-23, Windows, NVMe](2026-12-23-windows-nvme-blob-gc-cutoff.md): blob garbage collection cutoff 0.25, 0.1
  and 0 on overwrites (not publishable).
* [2026-12-23, Windows, NVMe](2026-12-23-windows-nvme-lz4.md): LZ4 block compression off against on, on
  random and half-compressible 1 KiB values (not publishable).
* [2026-12-23, Windows, NVMe](2026-12-23-windows-nvme-write-delay-attempt.md): proportional write delay against the
  fixed sleep. Not kept: p99 got worse and L0 backlog did not change.
* [2026-12-23, Windows, NVMe](2026-12-23-windows-nvme-l0-first-attempt.md): compacting L0 first under backlog.
  Not kept: no change in backlog, throughput or p99.
* [2026-12-24, Linux (GitHub runners)](2026-12-24-linux-ci-rocksdb.md): FerriteDB against
  RocksDB. T2 not met; scans ahead, default write speed well behind.
* [2026-12-24, Linux (GitHub runners)](2026-12-24-linux-ci-subcompaction.md): parallel
  compaction. Not kept: no gain, losses on some overwrites.
* [2026-12-25, Linux (GitHub runners)](2026-12-25-linux-ci-stall-thresholds.md): write stall thresholds.
* [2026-12-27, Linux (GitHub runners)](2026-12-27-linux-ci-stall-reads.md): reads during a write backlog with later stalls.
  Stalling later is faster for writes and explains part of the RocksDB gap.

`python bench/summarize.py FILE.jsonl` prints the tables.
