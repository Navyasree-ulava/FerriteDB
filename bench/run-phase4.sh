#!/usr/bin/env bash
# Runs the Phase 4 matrix for FerriteDB, one process per run, REPS times:
#   - before/after without --txn, alternating between the build in OLD_CHECKOUT
#     (-> OUT_PREFIX-old.jsonl) and the current build (-> OUT_PREFIX-new.jsonl);
#   - ycsb-f with and without transactions, current build only
#     (-> OUT_PREFIX-txn.jsonl).
# Usage: bench/run-phase4.sh OLD_CHECKOUT OUT_PREFIX   (run from the repository root)
#
# OUT_PREFIX should be outside the tracked tree (bench-data/ is ignored),
# otherwise the reports are flagged as coming from a dirty tree.
set -euo pipefail

usage="usage: bench/run-phase4.sh OLD_CHECKOUT OUT_PREFIX"
old_dir=$(cd "${1:?$usage}" && pwd)
prefix=${2:?$usage}
new_dir=$(pwd)
mkdir -p "$(dirname "$prefix")" bench-data
# Absolute, because the old binary runs from another directory.
prefix=$(cd "$(dirname "$prefix")" && pwd)/$(basename "$prefix")
data_dir=$new_dir/bench-data

reps=${REPS:-5}
keys=${KEYS:-200000}
ops=${OPS:-200000}
sync_ops=${SYNC_OPS:-4000}

# Reports are appended, so leftovers would be mixed into the new results.
for kind in old new txn; do
    if [ -e "$prefix-$kind.jsonl" ]; then
        echo "error: $prefix-$kind.jsonl already exists" >&2
        exit 1
    fi
done

build() { # checkout
    (cd "$1" && CARGO_TARGET_DIR="$1/target" cargo build --release -p ferrite-bench)
}
build "$old_dir"
build "$new_dir"

run() { # old|new|txn threads workload durability ops [extra flags...]
    local kind=$1 threads=$2 workload=$3 durability=$4 n_ops=$5
    shift 5
    local dir=$new_dir
    if [ "$kind" = old ]; then dir=$old_dir; fi
    local bin=$dir/target/release/ferrite-bench
    [ -x "$bin" ] || bin=$bin.exe
    # The harness records git_sha from its working directory.
    (cd "$dir" && "$bin" --engine ferritedb --threads "$threads" \
        --workload "$workload" --durability "$durability" -n "$keys" --ops "$n_ops" \
        --seed 42 --data-dir "$data_dir" --json-out "$prefix-$kind.jsonl" "$@" >/dev/null)
}

pair() { # threads workload durability ops
    local kind
    for kind in $order; do
        run "$kind" "$@"
    done
}

# Repetitions are the outer loop, so slow drift in the machine affects every
# configuration alike. Which build goes first swaps every repetition.
for rep in $(seq "$reps"); do
    echo "repetition $rep/$reps $(date +%T)"
    if (( rep % 2 )); then order="old new"; else order="new old"; fi
    for workload in readrandom scan fillrandom overwrite ycsb-a ycsb-f; do
        pair 1 "$workload" buffered "$ops"
    done
    for t in 1 8; do
        pair "$t" fillrandom sync "$sync_ops"
    done
    run txn 1 ycsb-f buffered "$ops" --txn
    run txn 4 ycsb-f buffered "$ops" --txn
    run txn 4 ycsb-f buffered "$ops"
done
