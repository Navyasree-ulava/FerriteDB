# Subcompactions (Phase 5, step D2, target T3)

Status: implemented behind `Options::max_subcompactions`, default 1 (off).
Not measured yet; the default stays at 1 until it is.

[Write latency](WRITE-LATENCY.md) found that compaction throughput on one
thread is what keeps L0 full. This splits **one** picked compaction into up to
`max_subcompactions` disjoint user-key ranges, merges them on parallel
threads, and installs the result as **one** version edit. Independent
compactions still never run at the same time, so picking, the compact pointers
and the rule "only the compaction thread removes files from a version" are
unchanged.

## Choosing the ranges

L0 files usually each span the whole key space, so their boundaries say
nothing; the index blocks do. An index block is already in memory once its
table is open, and names the last key of every data block.

1. Each input table gives up to 128 *anchors*: a key, and the bytes of data
   blocks since the previous anchor (`Table::key_anchors`).
2. A table whose values are about to be relocated costs more than its size.
   Its anchors are scaled up by its share of the blob files it references
   that are being relocated (a file's size split evenly over the input tables
   that name it). This is an estimate and only affects balance.
3. The number of ranges is `min(max_subcompactions, total / target_file_size)`,
   at least 1, so that small compactions do not start threads or produce tiny
   files.
4. The anchors are sorted by user key, and a boundary is put at the key where
   the running total passes each `i / n` of the bytes. Boundaries are strictly
   increasing; a key too heavy to split passes several at once and gives one
   boundary, so there can be fewer ranges than asked for.

A range is `[start, end)` in **user keys**; the first has no start and the
last no end, so the ranges always cover every input key.

## Invariants

* **All versions of a user key are in one range**, because boundaries are
  user keys. Whether a version is dropped depends only on the other versions
  of its key, `smallest_snapshot` (fixed at the pick, the same for all
  ranges) and the files below the output, so each range decides exactly what
  a single merge would.
* **Outputs stay sorted and disjoint.** Every range has its own table builder,
  and results are concatenated in range order. `Version::apply` still rejects
  an overlap.
* **File numbers** come from the same closure as before, which reserves the
  number in `pending_outputs` under `state` before the file is created. The
  compaction thread does not hold `state` while it waits for the others.
* **Blob accounting is additive.** An input pointer belongs to one entry and
  so to one range. Garbage is summed per blob file, relocated bytes in total.
  Each range writes its own blob files.
* **One directory sync and one edit**, after every range has finished.

## Threads and failure

The compaction thread works too, so `n` ranges start `n - 1` scoped threads,
which end with the compaction. Workers take ranges from a shared counter: if
a thread cannot be started, the others do its work.

The first range to fail records its error and sets a flag that the others poll
where they already poll for shutdown (each output file, every 4096 entries).
Once all have stopped, the files of every range are removed, finished ranges
included, and the compaction fails with that first error; nothing is
installed. A panic sets the same flag and then propagates to the compaction
thread, whose guard records it as the background error. Shutdown stops every
range the same way.

With one range there is no thread, flag or index walk: the merge runs on the
compaction thread as it did before.

## What it does not do

* Trivial moves are not merges and are not split.
* The flush thread is separate and is never blocked by a range, but the ranges
  do compete with it, and with the writers, for CPU and disk.
* Up to `n - 1` more output files per compaction, each possibly smaller than
  the target size.
* One key with very many versions cannot be split.

`Stats::subcompactions` counts the ranges merged by compactions that were
split, so 0 means that splitting never happened.
