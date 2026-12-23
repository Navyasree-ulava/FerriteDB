#!/usr/bin/env bash
# A/B matrix for large-value storage (key-value separation): FerriteDB with
# blobs off against blobs on, one process per run, REPS times, interleaved.
#
#   value sizes  100 B 1 KiB 4 KiB 16 KiB 64 KiB
#   workloads    fillrandom, overwrite (preload, then rewrite every key's worth
#                of ops), readrandom (settled), scan (settled)
#   configs      off | on (blob_value_threshold=$THRESHOLD)
#                and, at 100 B only, on-low (threshold $LOW_THRESHOLD): small
#                values below a low threshold are expected to LOSE.
#   optional     WITH_ROCKSDB=1 adds RocksDB without/with BlobDB (same
#                threshold); needs the rocksdb feature (libclang, C++ build).
#
# Usage: bench/run-blobs.sh OUT.jsonl      (run from the repository root)
#   then: python bench/summarize.py --paired OUT.jsonl
#
# Run on AC power with nothing else running. 5 reps x 5 sizes x 4 workloads x
# 2-3 configs is ~220 runs; use REPS, VALUE_SIZES or WORKLOADS to shorten it.
# OUT.jsonl should be outside the tracked tree (bench-data/ is ignored).
# Publish every row of the paired table, losses included.
set -euo pipefail

usage="usage: bench/run-blobs.sh OUT.jsonl"
out=${1:?$usage}
mkdir -p "$(dirname "$out")" bench-data
out=$(cd "$(dirname "$out")" && pwd)/$(basename "$out")
if [ -e "$out" ]; then
    echo "error: $out already exists (reports are appended)" >&2
    exit 1
fi

reps=${REPS:-5}
value_sizes=${VALUE_SIZES:-"100 1024 4096 16384 65536"}
workloads=${WORKLOADS:-"fillrandom overwrite readrandom scan"}
data_mb=${DATA_MB:-256}        # logical dataset size per run
max_keys=${MAX_KEYS:-1000000}
read_ops=${READ_OPS:-200000}   # upper bound for readrandom
scan_ops=${SCAN_OPS:-5000}
scan_len=${SCAN_LEN:-20}
threshold=${THRESHOLD:-512}
low_threshold=${LOW_THRESHOLD:-32}
with_rocksdb=${WITH_ROCKSDB:-0}
data_dir=$(pwd)/bench-data

features=()
if [ "$with_rocksdb" = 1 ]; then features=(--features rocksdb); fi
cargo build --release -p ferrite-bench "${features[@]}"
bin=target/release/ferrite-bench
[ -x "$bin" ] || bin=$bin.exe

run() { # value_size workload engine [extra flags...]
    local vs=$1 workload=$2 engine=$3
    shift 3
    local keys=$(( data_mb * 1048576 / (vs + 16) ))
    if (( keys > max_keys )); then keys=$max_keys; fi
    local ops=$keys extra=()
    case $workload in
        readrandom) if (( ops > read_ops )); then ops=$read_ops; fi; extra=(--settle) ;;
        scan) ops=$scan_ops; extra=(--settle --scan-len "$scan_len") ;;
        overwrite) extra=(--settle) ;;
    esac
    echo "  $engine $workload value=$vs keys=$keys ops=$ops $*"
    "$bin" --engine "$engine" --workload "$workload" --value-size "$vs" \
        --durability buffered -n "$keys" --ops "$ops" --seed 42 \
        --data-dir "$data_dir" --json-out "$out" "${extra[@]}" "$@" >/dev/null
}

# Configuration names for a value size; each is "engine:flag,flag,..." with
# commas standing for spaces, so the list can be rotated.
configs() { # value_size
    local vs=$1
    echo "ferritedb:"
    echo "ferritedb:--ferrite-opt,blob_value_threshold=$threshold"
    if [ "$vs" = 100 ]; then
        echo "ferritedb:--ferrite-opt,blob_value_threshold=$low_threshold"
    fi
    if [ "$with_rocksdb" = 1 ]; then
        echo "rocksdb:"
        echo "rocksdb:--rocksdb-opt,enable_blob_files=true,--rocksdb-opt,min_blob_size=$threshold"
    fi
}

# Repetitions are the outer loop so slow drift affects every configuration
# alike; the configuration order rotates every repetition.
for rep in $(seq "$reps"); do
    echo "repetition $rep/$reps $(date +%T)"
    for vs in $value_sizes; do
        for workload in $workloads; do
            mapfile -t cfgs < <(configs "$vs")
            n=${#cfgs[@]}
            for (( i = 0; i < n; i++ )); do
                cfg=${cfgs[(i + rep) % n]}
                engine=${cfg%%:*}
                flags=${cfg#*:}
                IFS=, read -r -a flag_array <<< "$flags"
                run "$vs" "$workload" "$engine" "${flag_array[@]}"
            done
        done
    done
done
echo "done: python bench/summarize.py --paired $out"
