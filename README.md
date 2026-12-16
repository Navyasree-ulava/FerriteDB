# FerriteDB

An embedded key-value storage engine written from scratch in Rust: an
LSM-tree with its own write-ahead log, memtable, SSTable format, compaction
and MVCC. No existing database engine is used internally.

> **Status: Phase 3 of [the roadmap](docs/ROADMAP.md) complete.** Reads,
> writes, range scans, crash recovery, leveled compaction, bloom filters and
> a block cache work and are tested. Concurrent writers share WAL writes
> through group commit and insert into the memtable in parallel; flushes and
> compactions run on background threads, and writers are slowed when
> compaction falls behind. There is no MVCC API yet. Not ready for production
> use.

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

## Layout

| Crate | Purpose |
|---|---|
| `crates/ferrite-core` | errors, internal keys, sequence numbers, checksums, `Env` file-system abstraction |
| `crates/ferrite-wal` | write-ahead log format, writer, recovery reader |
| `crates/ferrite-memtable` | arena-backed concurrent skiplist |
| `crates/ferrite-sstable` | sorted-table format: blocks, index, bloom filter, footer |
| `crates/ferrite-cache` | sharded S3-FIFO block cache |
| `crates/ferrite-lsm` | versions, manifest, flush, compaction, read path |
| `crates/ferritedb` | public API (`Db`, `Options`, `WriteBatch`) |
| `bench/ferrite-bench` | reproducible comparison harness (RocksDB, redb, sled, ...) |

Design notes: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).
Benchmark methodology: [docs/BENCHMARKING.md](docs/BENCHMARKING.md).

## Building

Requires stable Rust (pinned in `rust-toolchain.toml`). On Windows the MSVC
C++ Build Tools are required for linking.

```sh
cargo test --workspace
cargo run -p ferrite-bench --release -- --help
```

## License

Dual-licensed under MIT or Apache-2.0, at your option.
