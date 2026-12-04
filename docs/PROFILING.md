# Profiling

Optimize from measurements, not intuition. Every optimization PR attaches the
profile that motivated it and a before/after benchmark (see
[BENCHMARKING.md](BENCHMARKING.md)).

## Build profile

The workspace defines a `profiling` profile: release optimizations plus full
debug info, so stacks resolve to source lines.

```sh
cargo build -p ferrite-bench --profile profiling
# binary: target/profiling/ferrite-bench
```

`release` keeps line tables too (`debug = "line-tables-only"`), which is
usually enough for flamegraphs.

## CPU

| Platform | Tool | Command |
|---|---|---|
| Linux, macOS, Windows | [samply](https://github.com/mstange/samply) | `samply record target/profiling/ferrite-bench --engine ferrite --workload ycsb-a -n 1000000` |
| Linux | `perf` + [inferno](https://github.com/jonhoo/inferno) | `perf record -g --call-graph dwarf target/profiling/ferrite-bench ...` then `perf script \| inferno-collapse-perf \| inferno-flamegraph > flame.svg` |
| Linux, macOS | cargo-flamegraph | `cargo flamegraph -p ferrite-bench --profile profiling -- --engine ferrite ...` |
| Windows | Windows Performance Recorder / Superluminal | record, then inspect `ferrite-bench.exe` stacks |

Hardware counters (Linux) help explain why something is slow:

```sh
perf stat -e cycles,instructions,cache-misses,branch-misses,page-faults \
    target/profiling/ferrite-bench --engine ferrite --workload readrandom -n 1000000
```

## Memory

* **Peak RSS** comes with every harness report.
* **Allocation profiling:** [dhat-rs](https://docs.rs/dhat) behind a cargo
  feature on the bench binary (added in Phase 1) reports allocation counts
  and sizes per call site. Hot paths (memtable insert, block decode, point
  reads) should approach zero allocations per operation.
* **heaptrack** (Linux) works on the unmodified binary:
  `heaptrack target/profiling/ferrite-bench ...`.

## I/O

* Linux: `iostat -x 1` during a run for device utilization and queue depth;
  `strace -c -f` to count syscalls (`fsync`, `pread`, `write`).
* `/proc/self/io` deltas are already in the report as write amplification.
* Block-level tracing (`blktrace`, `biosnoop` from bcc) when investigating
  compaction I/O patterns.

## Concurrency (Phase 3+)

* Lock contention: `perf lock` (Linux) or samply's thread view.
* Off-CPU time: `perf sched` or bcc's `offcputime` to find threads waiting
  on locks, fsync or I/O.
