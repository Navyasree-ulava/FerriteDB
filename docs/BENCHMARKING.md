# Benchmarking methodology

Benchmark results are claims. This document sets the rules that make them
reproducible and fair. **A number that does not follow these rules is not
published, in the README or anywhere else.**

## Tools

| Tool | Measures | Where |
|---|---|---|
| `ferrite-bench` binary | end-to-end workloads: throughput, latency percentiles, RSS, disk, write amplification | `bench/ferrite-bench/src` |
| Criterion (`cargo bench`) | building blocks in isolation (CRC, encodings, block decode, skiplist ops) | `bench/ferrite-bench/benches` |

Criterion is great at statistically rigorous micro-benchmarks but isn't built
for long-running workloads with tail-latency percentiles, resident memory and
on-disk footprint. Those are what users feel, so macro workloads use the
custom runner.

## Running

```sh
# See what is compiled in (RocksDB needs --features rocksdb).
cargo run -p ferrite-bench --release -- --list-engines

# One engine, one workload, one process.
cargo run -p ferrite-bench --release -- \
    --engine redb --workload fillrandom -n 1000000 --value-size 100 \
    --durability sync --seed 42 --data-dir /mnt/nvme/bench-data \
    --json-out bench-results/2026-12-04-linux-nvme.jsonl

# Micro-benchmarks.
cargo bench -p ferrite-bench
```

Always run each engine/workload pair in **its own process**; peak RSS is
process-wide.

## Workloads

All keys are 16-byte zero-padded decimal ids. Values are incompressible random
bytes (the worst case for engines that compress; a compressibility option is
planned). The operation sequence comes from a seeded xoshiro256** generator
owned by the harness, so `--seed` reproduces it exactly across machines and
dependency upgrades.

| Workload | Preload | Timed operations | Key distribution |
|---|---|---|---|
| `fillseq` | – | `num_keys` inserts, ascending | sequential |
| `fillrandom` | – | `ops` inserts | uniform, with repeats |
| `overwrite` | yes | `ops` updates | uniform |
| `readrandom` | yes | `ops` point reads (all hit) | uniform |
| `scan` | yes | `ops` scans of `scan_len` keys | uniform start |
| `ycsb-a` | yes | 50% read, 50% update | Zipfian θ=0.99, scrambled |
| `ycsb-b` | yes | 95% read, 5% update | Zipfian |
| `ycsb-c` | yes | 100% read | Zipfian |
| `ycsb-d` | yes | 95% read, 5% insert | latest |
| `ycsb-e` | yes | 95% scan (length 1..`scan_len`), 5% insert | Zipfian start |
| `ycsb-f` | yes | 50% read, 50% read-modify-write | Zipfian |

Preloading uses each engine's fastest bulk path (big batches, no per-write
sync) and ends durable; it is timed separately and not part of throughput.

### Client threads

`--threads N` (default 1) issues the timed operations from `N` threads against
one open engine. Preload is always single-threaded. Every compiled-in adapter
accepts any `N`; how much runs in parallel is up to the engine (LMDB and redb,
for example, allow one write transaction at a time).

* `--ops` is the total across threads (`num_keys` for `fillseq`), split as
  evenly as possible. The clock runs from the moment the threads are released
  together until the last one finishes.
* Each thread draws operations and values from its own stream, derived from
  `--seed`, the thread index and `N`. With one thread the sequence is the same
  as in schema 1, which had no threads. With more, the operations each thread
  issues are reproducible but their interleaving is not.
* New keys are strided by `N`: in `fillseq`, thread `t` writes `t`, `t + N`,
  `t + 2N`, ... (so keys are ascending per thread, not globally), and `ycsb-d`
  and `ycsb-e` inserts are disjoint across threads.
* In `ycsb-d`, "latest" covers the preloaded keys and the reading thread's own
  inserts. Another thread's insert may not have happened yet, so it is never
  read, and all reads hit. This differs from YCSB, where clients share one
  insert counter.
* `ycsb-f` read-modify-write is a `get` followed by a `put` and is **not
  atomic**: another thread can write the key in between. It measures the cost
  of the two calls, not a transaction, unless `--txn` is given (below).
* Latency is per operation as seen by its thread, merged over all threads, so
  it includes time spent waiting for other clients. Only compare runs with the
  same thread count, unless thread scaling is the thing being measured.

### Transactions

`--txn` runs every `ycsb-f` read-modify-write as a transaction:
`db.transaction()`, `get_for_update`, `put`, `commit`. A commit that fails with
a conflict is retried in a new transaction until it succeeds. Reads stay plain
`get`s. Only the `ferritedb` engine and the `ycsb-f` workload accept the flag.

* An operation counts once, and its latency runs from the first attempt until
  the successful commit, so it includes its retries.
* The report's `aborts` field is the number of commits that failed with a
  conflict and were retried. It is 0 without `--txn`. The abort rate depends
  on the thread count and on key skew, so quote both with it.
* Reports from such runs carry `"txn": true`; the field is absent otherwise.
  Schema-2 reports written before these fields existed are non-transactional
  runs with no aborts. `bench/summarize.py` puts `--txn` runs in their own
  column.

`bench/run-phase4.sh OLD_CHECKOUT OUT_PREFIX` runs the Phase 4 matrix: an
alternating before/after comparison against the build in `OLD_CHECKOUT`, plus
the transactional runs on the current build.

### Settling and FerriteDB options

`--settle` waits, after the preload and before the timed phase, until the
engine has no background work left from the preload. For FerriteDB this is
`Db::wait_for_compactions`; the other adapters do nothing. The wait is not part
of `load_secs` or of throughput. It is off by default, so by default flushes
and compactions triggered by the preload can overlap the timed phase. Reports
from such runs carry `"settle": true`; the field is absent otherwise.

`--ferrite-opt key=value` (repeatable) overrides one FerriteDB option for
diagnosing or tuning runs. It is an error with any other engine.

| Key | Value |
|---|---|
| `concurrent_memtable_writes` | `true` or `false` |
| `block_cache_bytes` | bytes; `0` disables the cache |
| `write_buffer_size` | bytes, greater than 0 |
| `max_subcompactions` | greater than 0; most parallel key ranges per compaction (default 1; `engine_stats.subcompactions` counts them) |
| `compression` | `none` or `lz4` |
| `blob_value_threshold` | bytes, greater than 0; values at least this long go to blob files (default: off) |
| `blob_gc_age_cutoff` | fraction `0..=1` of the oldest blob files collected |
| `blob_gc_force_threshold` | fraction `0..=1`; garbage ratio that forces a collection |

The overrides are recorded in the report as `ferrite_opts` (absent when there
are none). `bench/summarize.py` gives each combination of `--txn`, `--settle`
and overrides its own column, so such runs are never merged with default ones.

## Durability: compare like with like

The most common way engine comparisons mislead is comparing a synced engine
with an unsynced one. Every report records the mode, and each adapter maps it
as closely as the engine allows:

| Harness mode | `sync` | `buffered` |
|---|---|---|
| FerriteDB | `Durability::Sync` | `Durability::Buffered` |
| redb | `Durability::Immediate` per commit | `Durability::None` |
| sled | `flush()` after each write | background flush (500 ms) |
| fjall | `persist(SyncData)` after each write | default (OS buffers) |
| LMDB | default (sync every commit) | `MDB_NOSYNC` (power loss can corrupt) |
| RocksDB | `WriteOptions::set_sync(true)` | `set_sync(false)` |

Each `put` is one acknowledged write (one transaction in redb). Batched-write
workloads, where engines amortize commits, are a separate benchmark and must
be labeled as such.

## Metrics

* **Throughput:** timed operations (all threads) ÷ wall-clock time of the timed phase. The
  final flush is reported separately.
* **Latency:** every operation is timed with `Instant` and recorded in an
  HdrHistogram (1 ns to 1 h, 3 significant digits); reported per operation
  type as p50/p95/p99/p99.9/max. Timer overhead (~20-40 ns) is included,
  which matters only for sub-microsecond in-memory operations.
* **Peak RSS:** process high-water mark (`VmHWM` on Linux, peak working set
  on Windows), so it includes the preload.
* **Disk usage:** total size of the data directory after the final flush.
  Engines that compact lazily may shrink later; report a post-compaction
  number separately when it matters.
* **Write amplification:** OS-level bytes written during the timed phase and
  final flush ÷ key+value bytes written by the workload. On Linux the source
  is `/proc/self/io` `write_bytes` (bytes sent to the storage layer). The
  Windows counter (`WriteTransferCount`) counts bytes handed to `WriteFile`,
  so it misses memory-mapped writes and is **not comparable** across engines
  with different I/O styles. Use Linux numbers for write amplification.
* **Correctness check:** `reads_found` must equal `reads_total` for workloads
  that only read preloaded keys. Otherwise the run is invalid.

### Value compressibility

By default values are random bytes, so they do not compress; that is the worst
case for an engine that compresses blocks. `--compressibility F` (0.0 to 1.0,
anything else is an error) makes the last `round(F * value_size)` bytes of every
value a repeating 8-byte filler (`FerriteD`) and keeps the leading bytes random,
in the spirit of db_bench's `compression_ratio`. The bytes depend only on
`--seed`, `--value-size` and `F`, so every engine stores identical values. With
the default 0.0 the values are byte-for-byte what earlier versions produced, so
existing results stay comparable.

The report records it as `compressibility` (omitted when 0.0; schema stays 3).
`summarize.py` adds it to the column label and the group key only when it is
non-zero, so old reports group as before and different compressibilities are
never mixed. Note a filler tail compresses far better than real data; read F as
a knob, not as a compression ratio.

### Large values (key-value separation)

`bench/run-blobs.sh OUT.jsonl` runs the A/B for blob storage, one process per
run, interleaved over `REPS` (default 5) repetitions with the configuration
order rotating each repetition. Value sizes 100 B, 1 KiB, 4 KiB, 16 KiB and
64 KiB; workloads `fillrandom`, `overwrite`, `readrandom` and `scan` (the last
three with `--settle`); the dataset is about `DATA_MB` (256) of logical data
per run. Configurations: blobs off, `blob_value_threshold=512`, and at 100 B
also a threshold of 32, which is expected to lose. `WITH_ROCKSDB=1` adds
RocksDB with and without BlobDB (`--rocksdb-opt enable_blob_files=true
--rocksdb-opt min_blob_size=512`, blob GC on; needs `--features rocksdb`).
The script is only a runner: run it on AC power, with nothing else running,
and publish the whole table, **including every workload where blobs lose**
(expected: `scan`, cold `readrandom`, 100 B values, and disk usage under
`overwrite` while garbage waits for collection).

`python bench/summarize.py --paired OUT.jsonl` prints, per configuration, the
median of the per-repetition ratios against the same engine without options
(throughput, p99, disk, space amplification, write amplification, peak RSS)
plus the blob garbage left at the end. Without `--paired` the report tables
have one column per configuration. Disk usage is read after the final flush
and does not wait for compactions, so it includes garbage not yet collected.
Space amplification is disk bytes per logical byte (`keys` x (key + value)),
which overstates it for `fillrandom` because repeated keys leave less live
data. Linux numbers are still owed before publishing.

### Engine statistics

From schema 3, FerriteDB reports carry `engine_stats`, for diagnosing a result;
the field is absent for other engines. It covers the timed phase only: counters
are read just before it starts and just after the last client thread finishes,
before the final flush. `files_start` and `files_end` are table files per level
(L0 first) at those two moments. Everything else is the difference between
them: `block_cache_hits`, `block_cache_misses`, `stall_micros`, `slowdowns`,
`stops`, and per level `bytes_compacted` (compaction input read from that
level), `tables_searched` and `filter_skips`.

The write path adds `write_groups` (published group commits),
`grouped_writers` (writers they committed, leaders included, so the ratio of
the two is the mean group size), `concurrent_insert_groups` (groups whose
members inserted into the memtable in parallel), `follower_wait_nanos` (time
followers were blocked waiting for their leader, summed over threads) and
`leader_latch_wait_nanos` (time leaders waited for their followers' inserts).
Reports written before these counters existed do not have them.

The blob counters are `blob_files`, `blob_bytes` and `blob_garbage_bytes`
(gauges: the value when the timed phase ended; garbage is an estimate and lags
behind collection) and `blob_bytes_written` and `blob_bytes_relocated`
(differences over the timed phase: blob bytes written by flushes and garbage
collection, and blob bytes compactions read back to rewrite). All are zero
without `blob_value_threshold` and absent in older reports.

Background flushes and compactions, including ones the preload triggered, run
during the timed phase and are counted. A compaction or stall is added when its
counter is updated, so work still in flight at the end may be missing.

### Per-interval timeline

`--interval-ms N` (off by default; 100 is the intended value) adds an optional
`timeline` field to the report. Without the flag the report is byte-identical
to before and `schema_version` stays 3. Each client thread buckets its
operations by **completion** time since the timed phase was released, so a
400 ms stop shows as empty intervals followed by one slow operation; threads'
buckets are merged at the end. The arrays, one entry per interval:

- `ops`: operations of any type completed; `write_p99_us`, `write_max_us`:
  latency of the writes (and read-modify-writes) completed, 0 when none.
- For FerriteDB only, from a sampler thread that reads the engine's stats once
  per interval (cheap counters, never the write path): `l0_files` (at the
  interval's end) and `stall_micros` (stall time accrued in the interval).
  `imm_memtables` is reserved for the immutable memtable count, which the
  engine does not expose publicly yet, so it is currently omitted. Other
  engines get only the first three arrays.

The last interval holds the operations that finish after the nominal end of the
run, so a run is never cut off. View one run with

```sh
python -B bench/summarize.py --timeline bench-results/run.jsonl
```

which prints per-second summaries, the intervals where write p99 jumped to over
five times its median or time was stalled, the number of empty intervals, the
worst interval's ops against the median, and the total time stalled. Take
timeline runs separately from throughput comparisons: a sampler thread is a
small extra load.

## Rules for publishable results

1. **Release build** (`--release`). Reports from debug builds are flagged and
   must never be published.
2. **Reference platform: Linux** on a dedicated machine or VM, data on a real
   SSD/NVMe file system (ext4 or XFS), **not tmpfs**. Windows and macOS
   results are fine for development but are labeled by platform.
3. **Dataset vs. memory:** state the dataset size relative to RAM. Read
   results where everything fits in the page cache measure memory, not
   storage; include at least one configuration larger than the cache
   (e.g. via a cgroup memory limit).
4. **Repeat** each configuration at least 5 times; report the median and the
   spread (min-max). Drop nothing without saying why.
5. **Quiet machine:** fixed CPU frequency governor (`performance`), no other
   load, `sync` and `echo 3 > /proc/sys/vm/drop_caches` between runs for
   cold-cache results.
6. **Same versions:** the committed `Cargo.lock` pins every engine. Reports
   carry the git SHA and a dirty flag; runs from a dirty tree are not
   published.
7. **Configuration disclosed:** default options unless a run is explicitly
   named as tuned (e.g. `rocksdb-blobdb`), with the full options listed.
8. **Every optimization gets a before/after comparison** against the previous
   baseline on the same machine, committed with the change.
9. **No cherry-picking:** publish the workloads where FerriteDB loses next to
   the ones where it wins.

## Comparing with RocksDB (T2, T3)

`bench/run-compare.sh` runs FerriteDB (with and without large-value storage)
against RocksDB at its defaults, RocksDB "matched" (FerriteDB's default 10-bit
bloom filters and 64 MiB block cache) and matched RocksDB with BlobDB.
`python bench/summarize.py --versus rocksdb:block_cache_bytes=67108864,bloom_bits_per_key=10 OUT.jsonl`
prints every configuration against the matched one.

It runs on GitHub's Linux machines (`.github/workflows/compare.yml`; push a
branch named `compare/<anything>`). Each run is limited to 1 GiB of memory with
a 2 GiB dataset. These are shared virtual machines, so ratios between runs on
one machine mean something and absolute numbers do not.

## Result files

`bench-results/` holds JSON-lines files, one report per line, named
`YYYY-MM-DD-<platform>-<storage>.jsonl`, plus a short `.md` describing the
machine (CPU, RAM, disk model, kernel, file system). The schema is
`ferrite_bench::report::Report`; `schema_version` changes whenever a field
changes meaning. Version 2 added `threads`; `bench/summarize.py` reads both and
treats version 1 reports as single-threaded.
