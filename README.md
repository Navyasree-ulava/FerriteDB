# FerriteDB

An embedded key-value storage engine written from scratch in Rust: an
LSM-tree with its own write-ahead log, memtable, SSTable format, compaction
and MVCC. No existing database engine is used internally.

> **Status: Phases 0-6 of [the roadmap](docs/ROADMAP.md) are complete. Not
> ready for production use.**

What works, with tests:

- Writes through a write-ahead log with group commit, `Sync` or `Buffered`
  durability, and crash recovery
- A lock-free skiplist memtable with parallel inserts
- SSTables with bloom filters, a block cache, leveled compaction on background
  threads
- Range scans, snapshots and optimistic transactions
- Optional LZ4 block compression and optional separate storage for large values
  (both off by default)

```rust
use ferritedb::{Db, Options};

let db = Db::open("path/to/db", Options::default())?;
db.put(b"key", b"value")?;
assert_eq!(db.get(b"key")?.as_deref(), Some(&b"value"[..]));
for entry in db.scan(b"a"..b"z")? {
    let (key, value) = entry?;
}
db.delete(b"key")?;
```

Snapshots read as of a point in time. Transactions read from a snapshot and
commit atomically, or fail with `Error::Conflict` if another writer got to
the same keys first:

```rust
let snapshot = db.snapshot();
db.put(b"key", b"new")?;
let before = snapshot.get(b"key")?; // does not see "new"

let mut txn = db.transaction();
if txn.get_for_update(b"key")?.as_deref() == Some(&b"new"[..]) {
    txn.put(b"key", b"newer");
}
txn.commit()?;
```

Isolation is snapshot isolation: only keys that are written or read with
`get_for_update` are checked for conflicts, so plain reads allow write skew.

Two complete programs are in `crates/ferritedb/examples`:

```sh
cargo run -p ferritedb --example students   # add, look up, list and remove
cargo run -p ferritedb --example bank       # transactions from several threads
```

## Performance

Measured against RocksDB on GitHub's shared Linux runners (4 vCPU, 2 GiB of
data, 1 GiB memory limit, buffered writes, one client thread, 5 repetitions).
The figures are FerriteDB's speed divided by RocksDB's, so below 1.0 means
FerriteDB is slower.

| Workload, values of 1-16 KiB | FerriteDB / RocksDB |
|---|---|
| Random inserts and overwrites, both at default settings | **0.4-0.7** |
| Random inserts, both storing large values separately | **0.84-0.88** |
| Point reads, default settings | about 1 (within 10%) |
| Range scans, default settings | 1.3-1.7 |

The write figure at default settings was 0.5-0.7 with a 1 GiB memory limit and
0.4-0.6 with 2 GiB
([second run](bench-results/2026-12-25-linux-ci-stall-thresholds.md)). Those
runs, and the table above, used the older stall thresholds, which slowed writers
sooner than RocksDB does. The defaults are now RocksDB's (20 and 36 files in
L0), which gave 0.6-0.7 in the second run, and reads held up
([measurement](bench-results/2026-12-27-linux-ci-stall-reads.md)).

The roadmap's goals of beating RocksDB on large-value writes and on write tail
latency are **not met**. Virtual machines are noisy, some 16 KiB RocksDB runs
did not finish, and small values were not compared with RocksDB. Read the
[full tables and caveats](bench-results/2026-12-24-linux-ci-rocksdb.md) before
quoting any of this. Every result, including the experiments that failed, is in
[bench-results](bench-results/README.md).

## Layout

| Crate | Purpose |
|---|---|
| `crates/ferrite-core` | errors, internal keys, sequence numbers, checksums, `Env` file-system abstraction |
| `crates/ferrite-wal` | write-ahead log format, writer, recovery reader |
| `crates/ferrite-memtable` | arena-backed concurrent skiplist |
| `crates/ferrite-sstable` | sorted-table format: blocks, index, bloom filter, footer |
| `crates/ferrite-cache` | sharded S3-FIFO block cache |
| `crates/ferrite-lsm` | versions, manifest, flush, compaction, read path |
| `crates/ferritedb` | public API (`Db`, `Options`, `WriteBatch`, `Snapshot`, `Transaction`) |
| `crates/ferrite-tools` | command line viewer for log, MANIFEST and table files |
| `bench/ferrite-bench` | reproducible comparison harness (RocksDB, redb, sled, ...) |

Design notes: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).
Testing (fault injection, crash loop, Miri, Loom):
[docs/TESTING.md](docs/TESTING.md).
Benchmark methodology: [docs/BENCHMARKING.md](docs/BENCHMARKING.md).

## Looking inside the files

With the database closed:

```sh
cargo run -p ferrite-tools -- wal-dump path/to/db/000007.log
cargo run -p ferrite-tools -- manifest-dump path/to/db/MANIFEST-000005
cargo run -p ferrite-tools -- sst-dump path/to/db/000009.sst
```

The file numbers differ from database to database.

## Repairing a database

If a database no longer opens, copy what can be read into a new one:

```sh
cargo run -p ferrite-tools -- repair path/to/db path/to/new-db
```

The damaged files are left as they are. Anything that could not be read is
listed, and if the command fails partway the new directory is incomplete. A
repaired database can bring back a key that was deleted shortly before the
damage. The new database needs its own disk space.

## Building

Requires stable Rust (pinned in `rust-toolchain.toml`). On Windows the MSVC
C++ Build Tools are required for linking.

```sh
cargo test --workspace
cargo run -p ferrite-bench --release -- --help
```

## License

Dual-licensed under MIT or Apache-2.0, at your option.
