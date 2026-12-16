#!/usr/bin/env bash
# Runs the thread-scaling matrix: every engine at each client thread count,
# one process per run, REPS times.
# Usage: bench/run-scaling.sh OUT.jsonl   (run from the repository root)
#
# OUT should be outside the tracked tree (bench-data/ is ignored), otherwise
# the reports are flagged as coming from a dirty tree.
set -euo pipefail

out=${1:?usage: bench/run-scaling.sh OUT.jsonl}
reps=${REPS:-5}
engines=${ENGINES:-"ferritedb fjall lmdb redb sled"}
threads=${THREADS:-"1 2 4 8"}
keys=${KEYS:-200000}
ops=${OPS:-200000}
sync_ops=${SYNC_OPS:-4000}

cargo build --release -p ferrite-bench
bin=target/release/ferrite-bench
[ -x "$bin" ] || bin=$bin.exe

run() { # engine threads workload durability ops
    "$bin" --engine "$1" --threads "$2" --workload "$3" --durability "$4" \
        -n "$keys" --ops "$5" --seed 42 --data-dir bench-data --json-out "$out" >/dev/null
}

# Repetitions are the outer loop, and engines the inner one, so that slow
# drift in the machine affects every configuration alike.
for rep in $(seq "$reps"); do
    echo "repetition $rep/$reps $(date +%T)"
    for t in $threads; do
        for engine in $engines; do
            run "$engine" "$t" fillrandom sync "$sync_ops"
            run "$engine" "$t" fillrandom buffered "$ops"
            run "$engine" "$t" ycsb-a buffered "$ops"
        done
    done
done
