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

## Fuzzing

`fuzz/` holds cargo-fuzz targets for the code that reads database files: the
log (raw bytes, and fragments with correct checksums), write batch records,
MANIFEST recovery, table blocks and whole tables. They need a nightly
compiler and Linux, so `.github/workflows/fuzz.yml` runs them, three minutes
each, when the engine changes and weekly. To run one by hand:

```sh
cargo +nightly fuzz run table
```

## Failing disks

`MemFs::inject` makes one operation, or that one and all after it, fail: as an
I/O error, a full disk, or an append that writes half its data.
`crates/ferritedb/tests/faults.rs` does this at every operation of a workload
that flushes and compacts, then closes the database or cuts the power, reopens
it and compares it with the acknowledged writes. It found that a half-written
MANIFEST record could be followed by another, leaving a database that would not
open (fixed in `VersionSet::log_and_apply`).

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

The models in `snapshot.rs` check snapshot registration against compaction:
a writer puts and flushes a second version of a key, a compactor (under the
`state` mutex) computes the oldest readable number through the real
`SnapshotList` and keeps what the merge rule keeps, and the main thread takes
a snapshot, then loads the SuperVersion and must read the key's value at the
snapshot's number. A `should_panic` model that loads the visible number
before taking the list lock shows the check can fail.

There is no loom model of the memtable switch and background flush
handshake: it lives in `DbInner`, interleaved with file I/O on `std`
primitives, and a model would check a copy rather than the engine's code.
Instead `ferrite-lsm/src/background_tests.rs` drives it deterministically
with a file system that holds a table write until the test releases it:
writers stall while the immutable queue is full and resume; a flush or
compaction output survives an obsolete-file cleanup run while it is
pending; dropping the database while a flush is blocked waits for it and
then reopens cleanly; three immutable memtables are replayed after a crash
(the flush must record the next memtable's WAL); a failed table write wakes
a stalled writer and fails later writes; and shutdown cancels a long
compaction within a bounded amount of work. Each of these was checked to
fail when the corresponding protection is removed. The held write times out
after 30 s, so a failing assertion cannot hang the test in `Db::drop`.

`ferrite-lsm/src/snapshot_tests.rs` uses the same file system for snapshots:
a snapshot taken while a compaction picked before it holds its first output
write, and one taken before the pick, still read their version after the key
is overwritten and the old versions are merged with the new one. A retention
test holds two snapshots across overwrites and deletes of 300 keys while the
data sinks to the bottom level, checks each snapshot's point reads and scan
against its own model, then drops them, rewrites every key and checks the
table bytes fall by more than half. A scan iterator keeps reading as of its
snapshot after the snapshot is dropped and its versions are compacted away.
A key overwritten 1,000 times under a snapshot, far past every level's limit,
must not keep the compaction thread busy: the writer finishes,
`wait_for_compactions` returns and the counters then stay still.

Negative control: the test-only flag `compaction_ignores_snapshots` makes
compaction use the visible number as if no snapshot existed. With it set,
the retention test and both race tests fail (the snapshots read the newer
value or nothing); they are kept as `should_panic` tests so the controls run
on every `cargo test`.

`ferrite-lsm/src/conflict_tests.rs` tests conflict validation in the write
queue, each test with concurrent memtable inserts on and off. Groups are
formed with the gated WAL from `group_commit_tests.rs` (a plain write blocks
in its sync while the members queue behind it one at a time). In one group,
of two transactions from the same snapshot writing the same key the first
wins and the second conflicts, while a plain write next to them commits; the
group takes one sync and one WAL record holding only the accepted writes,
numbered without a gap, and the rejected write is absent after a clean
reopen and after a `MemFs` crash. A plain write earlier in the group rejects
a transaction on its key; one later in the group does not. A rejected leader
still commits its followers; a group of rejected members writes no record
and uses no sequence number; a transaction that only read for update is
validated but writes nothing. Across groups, a write (or delete) after the
snapshot conflicts and one at or before it does not. A delete after the
snapshot, compacted down to the bottom level, still conflicts. An injected
read error fails only its member, without a background error, and a
rejected member keeps its `Conflict` when its leader panics after
validation. Negative controls (`should_panic`): the test-only flag
`skip_same_group_check` makes both same-group tests miss their conflict,
and `compaction_ignores_snapshots` lets compaction drop the tombstone so the
bottom-level conflict is missed.

Long-running randomized tests (crash loops, big proptest case counts) run
behind `--ignored` or an environment variable so `cargo test` stays fast;
CI runs them on a schedule.

## Concurrency stress tests

`crates/ferritedb/tests/concurrency.rs` runs several threads against one
database (on `MemFs` and on a temporary directory with `StdFs`), with a tiny
write buffer so flushes and compactions run constantly, and a mix of `Sync`,
`Buffered` and `None` durability. A global logical clock (an `AtomicU64`,
`SeqCst`) stamps every operation when it is invoked and when it responds. The
checker then rejects any history that real-time order alone proves illegal:

* reads from the future, and stale reads (the returned write had already been
  overwritten by a write that completed before the read began);
* non-monotonic reads (a read that began after another finished returns an
  older write);
* scans that are unsorted, have duplicate keys, or miss or invent a key (each
  key of a scan is judged like a read over the scan's interval);
* torn batches (the two keys of a batch pair seen with different values).

The workloads are single-writer registers, batch pairs, multi-writer unique
values, and multi-writer values with deletes. A final scan after all threads
finish is checked too. Two snapshot readers run next to every workload and
check repeatable reads: each takes a snapshot, reads every key, lets the
writers churn (sleeping up to 2 ms, or forcing a flush one time in 16), reads
every key again and scans; the two reads and the scan must be equal, every
value must decode, and in the pairs workload the two keys of a pair must be
equal. Readers sleep 5 ms between snapshots, which leaves the CPU to the
writers and gives compaction gaps with no snapshot. Checked to fail when
`Snapshot::get` reads at the current number instead of its own. Negative controls feed the checker hand-made histories
(stale read, torn pair, future read, non-monotonic reads, missing key,
unsorted scan) and assert that each is reported.

| Variable | Default | Meaning |
|---|---|---|
| `FERRITE_STRESS_SEED` | current time | base seed (decimal or `0x` hex); printed when a test fails |
| `FERRITE_STRESS_OPS` | 600 | operations per thread |
| `FERRITE_STRESS_THREADS` | 4 | worker threads |

Long-run recipe:

```sh
FERRITE_STRESS_OPS=20000 FERRITE_STRESS_THREADS=8 \
  cargo test --release -p ferritedb --test concurrency
# loop with fresh seeds until one fails
for i in $(seq 1 50); do
  cargo test --release -p ferritedb --test concurrency -q || break
done
# reproduce a failure
FERRITE_STRESS_SEED=<seed> FERRITE_STRESS_OPS=<ops> FERRITE_STRESS_THREADS=<n> \
  cargo test -p ferritedb --test concurrency <test name>
```

Thread interleavings are not reproducible from the seed alone (the seed fixes
each thread's operations, not the scheduler), so a failure may need several
runs with the same seed to reappear.

## Snapshot isolation under concurrency

`crates/ferrite-lsm/src/si_tests.rs` is a white-box checker. Four threads
(on `MemFs`, with the tiny buffers above, concurrent memtable inserts on and
off) run random transactions: 1-4 point reads, a third of them with
`get_for_update`, 1-3 puts or deletes of unique values (none one time in
16, so read-only validation runs too), a scan one time in 5, in random
order. These are mixed with plain write batches and snapshot reads, at all
three durabilities; half the key picks go to four hot keys so that
conflicts are frequent. Each thread tags its writes through the test-only
thread-local `COMMIT_TAG`, and the write queue appends a `CommitRecord` per
group member to the test-only `commit_log`: accepted or rejected, how many
entries it wrote, and its *point*, the sequence number of the newest write
ordered before it (the last published number plus the entries of the
members accepted before it in its group). An accepted write is numbered
from `point + 1`; a checked write was validated against exactly the writes
up to `point`. From the records and the batches the threads logged, the
checker rebuilds every committed write with its sequence number and checks:

* the numbers are exactly `1..=n`, and every outcome a caller got matches
  its record (no record for a write that was never queued);
* (a) every read returns the transaction's own buffered write if it has
  one, otherwise the newest committed write at or below its snapshot;
* (b) first committer wins: no committed transaction checks (writes, or
  read for update) a key written in `(snapshot, point]`;
* (c) no false conflicts: every rejected transaction checks such a key.
  Deletes count as writes (a tombstone conflicts even for a key that was
  absent), and so do earlier accepted members of the same group, whose
  entries lie between the last published number and the point; rejected
  members do not;
* (d) every scan (snapshot or transaction) equals the model at its snapshot
  with the transaction's own writes in the range applied on top; a final
  scan checks the end state.

The workload also has to commit, conflict and compact, or the test fails.
Negative controls: hand-made histories break each rule (stale read, a read
that ignores its own write, a read from after the snapshot, a lost update, a
missed same-group tombstone, conflicts with nothing newer, with an unchecked
key and with a later write, scans showing a deleted key or missing an own
write, missing records and sequence gaps) and must be reported. With the
`skip_same_group_check` hook, a gated group of two transactions writing one
key must produce exactly one (b) violation, and the random workload must
produce one within five short runs (in practice every run reports several).
Checked by hand to fail when `Snapshot::get` or `Snapshot::scan` reads at
the current number ((a), (d)) and when the conflict check uses `>=` instead
of `>` ((c)).

`crates/ferritedb/tests/transactions.rs` tests the same through the public
API, on `MemFs` and on `StdFs` in a temporary directory, with
`small_options(1024)`:

* bank: 16 accounts of 1,000; threads transfer random amounts between two
  accounts (reading them with `get` or `get_for_update`, committing with
  `Sync` or `Buffered`), retrying on conflict; two readers sum every account
  from one snapshot by point reads and by a scan, through a `Snapshot` or a
  read-only `Transaction`. Every sum is 16,000, and so is the total after
  the workload and after reopening;
* counter: threads increment one key in transactions, without retrying, next
  to unrelated writes; the final value, before and after reopening, is the
  number of successful commits, and some commits must have conflicted;
* crash: during the bank workload on `MemFs`, the power is cut after about
  half the transfers (every later mutation fails), the database is dropped,
  `MemFs::crash` runs (`DropUnsynced`, then three `TornTail` seeds), and
  after reopening the total is intact. `Durability::None` is left out on
  purpose: a transfer that read an unlogged transfer can survive it, which
  is documented behaviour (see `Transaction`).

Checked by hand to fail (all five tests) when the conflict check never
reports a newer version, and (the crash test) when transfers use
`Durability::None`.

Both files use the stress variables above: `FERRITE_STRESS_OPS` is
operations per thread in `si_tests` (default 2,000) and transactions per
thread in `transactions.rs` (default 500; 200 for the crash test, which
runs four crashes). The defaults take a few seconds each in a debug build.

```sh
FERRITE_STRESS_OPS=20000 FERRITE_STRESS_THREADS=8 \
  cargo test --release -p ferrite-lsm --lib si_tests
FERRITE_STRESS_OPS=5000 cargo test --release -p ferritedb --test transactions
```

## Process-kill crash loop

`crates/ferritedb/tests/kill.rs` re-runs its own test binary as a child
process, which writes batches of two keys from four threads (mixed `Sync` and
`Buffered`) to a database in a temporary directory and prints an
acknowledgement after each write returns. The parent kills the child 10-300 ms
after it has opened the database, reopens the directory and checks that every
acknowledged write is present, each thread's writes are a gap-free prefix with
at most the one in-flight write beyond the acknowledged ones, batches are
whole, and there are no unknown keys or wrong values. Five children in a row
use the same directory, and each recovery must also reproduce what the earlier
ones returned.

A process kill leaves the OS page cache intact, so this does not test power
loss; that is what the `MemFs` crash tests are for.

With `FERRITE_KILL_BLOB=1` the same loop runs with key-value separation on:
the threshold is 58 bytes and values are 18 to 97 bytes, so kills land on
databases holding both inline values and value pointers, during flushes that
write blob files and compactions that relocate values.

It is `#[ignore]`d, and runs nightly on Linux, Windows and macOS, with
separation off and on (`.github/workflows/kill.yml`, which can also be started
by hand).

```sh
cargo test -p ferritedb --release --test kill -- --ignored --nocapture
FERRITE_KILL_ITERS=500 cargo test -p ferritedb --release --test kill -- --ignored --nocapture
FERRITE_KILL_BLOB=1 FERRITE_KILL_ITERS=500 cargo test -p ferritedb --release --test kill -- --ignored --nocapture
```

| Variable | Default | Meaning |
|---|---|---|
| `FERRITE_KILL_ITERS` | 25 | children spawned and killed (about 0.3 s each) |
| `FERRITE_KILL_SEED` | current time | seed for kill times and durability choices (decimal or `0x` hex); printed when the test fails |
| `FERRITE_KILL_BLOB` | unset | `1` turns key-value separation on |

When the test fails it keeps the database directory and prints its path. The
seed does not fix the scheduler or the exact instruction a kill lands on, so a
failure may need several runs to reappear.

## Reproducing failures

Every randomized test prints its seed on failure. Re-run with that seed
(`PROPTEST_` env vars for proptest; an explicit seed argument for crash
tests) and turn the minimized case into a regression test.
