# Benchmark results

Committed results, one JSON report per line, produced by `ferrite-bench
--json-out`. File naming and the rules a run must follow before it lands
here are in [docs/BENCHMARKING.md](../docs/BENCHMARKING.md#result-files).

* [2026-12-08, Windows, NVMe](2026-12-08-windows-nvme.md): Phase 1
  development baseline (not publishable; see the file for why).
* [2026-12-11, Windows, NVMe](2026-12-11-windows-nvme.md): Phase 2 against
  Phase 1 on the same machine (not publishable).

`python bench/summarize.py FILE.jsonl` prints the tables.
