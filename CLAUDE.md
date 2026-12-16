# FerriteDB: working notes for AI assistants

An LSM-tree key-value engine in Rust. Read `docs/ROADMAP.md` for the current
phase and `docs/ARCHITECTURE.md` before changing engine internals. Do not
re-derive what those files already say.

## Workflow

- Each roadmap phase needs the user's explicit approval before it starts.
  Plan first, and never implement two phases at once.
- One commit per finished feature, with a descriptive human-style message.
  No `Co-Authored-By` or other AI attribution. Do not push unless asked.
- Verify each feature before starting the next:
  1. its own tests
  2. `cargo test --workspace`
  3. `cargo clippy --workspace --all-targets -- -D warnings`
  4. `cargo fmt --all --check`
  5. `cargo build --release`
- Benchmark claims must be measured, never invented. Follow
  `docs/BENCHMARKING.md`, and publish the workloads we lose next to the ones
  we win.

## Using context efficiently

- Search before reading: use Grep or Glob, then read only the line range
  needed. Do not read whole files, `Cargo.lock` or `bench-results/*.jsonl`.
- Pipe cargo output through `tail` or `grep 'test result\|FAILED\|error'`
  rather than printing it all. Read the full output only for a failure.
- Run one crate's tests while iterating (`cargo test -p ferrite-lsm`); run the
  whole workspace once per feature.
- Delegate by difficulty: Opus for design and concurrency, Sonnet for
  well-specified implementation, Haiku for mechanical edits. Do trivial edits
  inline. Subagents start with no context, so give them file paths and the
  constraints. Tell them not to build while a benchmark is running.
- Keep one task per turn and finish it before moving on. Record decisions in
  `docs/` or the roadmap, not only in the conversation.
- Keep scratch files in the session scratchpad or in `bench-data/` (ignored),
  never in tracked directories.

## Project facts that are not obvious from the code

- Windows is the development machine. Linux numbers are owed before any
  result can be published.
- `ferrite-bench` records `git_sha` from its working directory, not from the
  binary. To benchmark an older build, run it from a checkout of that commit.
- Benchmarks are timing-sensitive: do not build or run anything heavy while
  one is running. Speed on this laptop drifts, so compare builds by running
  them alternately and look at paired ratios.
- Unsafe code is confined to `ferrite-memtable` (`arena.rs`, `skiplist.rs`) plus
  hardware CRC32C in `ferrite-core/src/checksum.rs`; every unsafe block needs a
  `// SAFETY:` comment. MSRV is 1.89.
- `bench-data/` is ignored scratch space. Published results go in
  `bench-results/` with a short `.md` describing the machine.
