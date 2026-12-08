#!/usr/bin/env bash
# Runs the baseline matrix: every engine, one process per run, REPS times.
# Usage: bench/run-baseline.sh OUT.jsonl   (run from the repository root)
#
# OUT should be outside the tracked tree (bench-data/ is ignored), otherwise
# the reports are flagged as coming from a dirty tree.
set -euo pipefail

out=${1:?usage: bench/run-baseline.sh OUT.jsonl}
reps=${REPS:-5}
engines=${ENGINES:-"ferritedb fjall lmdb redb sled"}

cargo build --release -p ferrite-bench
bin=target/release/ferrite-bench
[ -x "$bin" ] || bin=$bin.exe

run() { # engine workload durability num_keys ops
    "$bin" --engine "$1" --workload "$2" --durability "$3" -n "$4" --ops "$5" \
        --seed 42 --data-dir bench-data --json-out "$out" >/dev/null
}

# Repetitions are the outer loop so that slow drift in the machine affects
# every configuration alike.
for rep in $(seq "$reps"); do
    echo "repetition $rep/$reps"
    for engine in $engines; do
        echo "  $engine"
        for w in fillseq fillrandom overwrite readrandom scan \
            ycsb-a ycsb-b ycsb-c ycsb-d ycsb-e ycsb-f; do
            run "$engine" "$w" buffered 200000 200000
        done
        # Synced writes cost milliseconds each, so fewer of them. fillseq
        # always writes num_keys, hence the smaller key count there.
        run "$engine" fillseq sync 2000 2000
        for w in fillrandom overwrite ycsb-a ycsb-f; do
            run "$engine" "$w" sync 200000 2000
        done
        # Large enough that FerriteDB flushes several tables.
        run "$engine" readrandom buffered 2000000 200000
    done
done
