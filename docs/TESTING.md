# Testing strategy

A storage engine is only useful if it never loses acknowledged data and never
returns wrong data. Tests are organized by the guarantee they protect.

| Layer | Technique | Guarantee | From |
|---|---|---|---|
| Unit | example-based tests next to the code | encodings round-trip, formats parse, edge cases | Phase 0 |
| Model-based | `proptest`: random op sequences run against FerriteDB and a `BTreeMap`, results compared after every step and after reopen | get/scan semantics, persistence | Phase 1 |
| Crash | random workload on `MemFs`, `crash()` at a random point (also `CrashMode::TornTail`), reopen, check every acknowledged synced write is present and nothing unacknowledged is half-applied | durability and atomicity | Phase 1 |
| Corruption | flip bits and truncate WAL/SSTable/MANIFEST files | corruption is detected and reported, never silently returned as data | Phase 1 |
| Concurrency | `loom` model checking of the skiplist, SuperVersion and write-group latch; multi-threaded stress tests with a history checker | no data races, lost updates or torn reads | Phase 3 |
| UB | Miri on crates with `unsafe` (CI) | no undefined behaviour in the arena/skiplist | Phase 1 |
| Process crash | kill -9 a writer process on real disk in a loop, then verify | the real OS/file-system path, not just `MemFs` | Phase 3 |
| Fuzzing | `cargo-fuzz` on parsers fed arbitrary bytes | parsers never panic or loop on hostile input | Phase 6 |
| Fault injection | `MemFs` failing syncs, short writes, ENOSPC | errors propagate; the database stays consistent or read-only | Phase 6 |

## The `MemFs` crash model

`MemFs` (`ferrite-core/src/fs.rs`) is stricter than real file systems on
purpose. After `crash()`:

* file contents revert to their last `sync`ed length (or, with `TornTail`, a
  random prefix of the unsynced tail survives);
* directory entries (creates, renames, removes) revert to their state at the
  last `sync_dir` of that directory;
* every open handle fails.

If the engine is correct under this model, it is correct on ext4, XFS, APFS
and NTFS, which all give at least these guarantees.

## Running

```sh
cargo test --workspace                 # everything
cargo test --workspace --release       # optimizer-dependent bugs
cargo test -p ferrite-core fs::        # one module
cargo +nightly miri test -p ferrite-core -p ferrite-memtable

# loom model checking (separate target dir keeps the normal build cache valid)
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
  cargo test -p ferrite-memtable -p ferrite-lsm --release --lib loom
```

The `ferrite-lsm` models check the SuperVersion load order
(`super_version.rs`): a writer that inserts and flushes, a compactor that
keeps only the newest version of a key, and a reader that must always see a
value that was current at some point during its read. A `should_panic` model
with the load order reversed shows the check can fail. Under `cfg(loom)` the
`ArcSwap` is replaced by a loom `RwLock<Arc<_>>`; the engine itself is not
modelled, only the protocol type it uses. The models in `latch.rs` check
concurrent memtable inserts within a write group: a leader and a follower
each insert one entry with `Relaxed` stores, and a reader must find every
entry at or below the visible sequence number. Only the latch orders the
follower's insert before the leader's publish; a `should_panic` model that
publishes without waiting shows the check can fail, and another checks that
a failed follower keeps the group unpublished.

Long-running randomized tests (crash loops, big proptest case counts) run
behind `--ignored` or an environment variable so `cargo test` stays fast;
CI runs them on a schedule.

## Reproducing failures

Every randomized test prints its seed on failure. Re-run with that seed
(`PROPTEST_` env vars for proptest; an explicit seed argument for crash
tests) and turn the minimized case into a regression test.
