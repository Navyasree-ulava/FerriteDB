#!/usr/bin/env bash
# FerriteDB against RocksDB on Linux: the roadmap's T2 (write-heavy, values of
# 1 KiB and up) and T3 (p99/p99.9 write latency under sustained load).
#
#   configs    ferritedb, ferritedb with large-value storage,
#              rocksdb (its defaults), rocksdb "matched" (same bloom bits and
#              block cache as FerriteDB), matched plus BlobDB
#   workloads  fillrandom, overwrite, readrandom, scan
#
# Usage: bench/run-compare.sh OUT.jsonl      (from the repository root, Linux)
#   then: python3 bench/summarize.py --versus "$MATCHED" OUT.jsonl
#
# Environment: VALUE_SIZES, WORKLOADS, REPS, DATA_MB, MEMORY_MAX. With
# MEMORY_MAX set (e.g. 1G) every run is put in a cgroup of that size (needs
# sudo and systemd), so that a dataset larger than the limit is really read
# from disk and not from the page cache.
set -euo pipefail

usage="usage: bench/run-compare.sh OUT.jsonl"
out=${1:?$usage}
mkdir -p "$(dirname "$out")" bench-data
out=$(cd "$(dirname "$out")" && pwd)/$(basename "$out")
if [ -e "$out" ]; then
    echo "error: $out already exists (reports are appended)" >&2
    exit 1
fi

reps=${REPS:-5}
value_sizes=${VALUE_SIZES:-"1024 4096 16384"}
workloads=${WORKLOADS:-"fillrandom overwrite readrandom scan"}
data_mb=${DATA_MB:-2048}
memory_max=${MEMORY_MAX:-}
threshold=512
matched="block_cache_bytes=67108864,bloom_bits_per_key=10"
data_dir=$(pwd)/bench-data

cargo build --release -p ferrite-bench --features rocksdb
bin=$(pwd)/target/release/ferrite-bench

limit=()
if [ -n "$memory_max" ]; then
    limit=(sudo systemd-run --scope --quiet -p "MemoryMax=$memory_max" -p MemorySwapMax=0
        --uid="$(id -u)" --gid="$(id -g)")
fi

# Fail now, not hours in, if the binary cannot run inside the limit.
"${limit[@]}" "$bin" --list-engines

rocks() { # options, comma separated
    local IFS=, o
    for o in $1; do printf -- '--rocksdb-opt %s ' "$o"; done
}

configs=(
    "ferritedb"
    "ferritedb --ferrite-opt blob_value_threshold=$threshold"
    "rocksdb"
    "rocksdb $(rocks "$matched")"
    "rocksdb $(rocks "$matched,enable_blob_files=true,min_blob_size=$threshold")"
)

# CONFIG_SET=triggers: does FerriteDB write slowly because it stalls writers at
# 8/12 L0 files where RocksDB waits for 20/36?
if [ "${CONFIG_SET:-compare}" = triggers ]; then
    late="--ferrite-opt level0_slowdown_writes_trigger=20 --ferrite-opt level0_stop_writes_trigger=36"
    blob="--ferrite-opt blob_value_threshold=$threshold"
    configs=("ferritedb" "ferritedb $late" "ferritedb $blob" "ferritedb $blob $late" "rocksdb")
fi

run() { # value_size workload engine [extra flags...]
    local vs=$1 workload=$2 engine=$3
    shift 3
    local keys=$(( data_mb * 1048576 / (vs + 16) ))
    local ops=$keys extra=()
    case $workload in
        overwrite) extra=(--settle --interval-ms 100) ;;
        readrandom) if (( ops > 100000 )); then ops=100000; fi; extra=(--settle) ;;
        read-while-writing) extra=(--settle --interval-ms 100) ;;
        ycsb-a) if (( ops > 200000 )); then ops=200000; fi; extra=(--settle) ;;
        scan) ops=2000; extra=(--settle --scan-len 20) ;;
    esac
    echo "$(date +%T) $engine $workload value=$vs keys=$keys ops=$ops $*"
    sync
    if ! "${limit[@]}" "$bin" --engine "$engine" --workload "$workload" --value-size "$vs" \
        --durability buffered -n "$keys" --ops "$ops" --seed 42 \
        --data-dir "$data_dir" --json-out "$out" "${extra[@]}" "$@" >/dev/null; then
        echo "FAILED: $engine $workload value=$vs $*"
    fi
}

# Repetitions outside, configuration order rotating, as in run-blobs.sh.
for rep in $(seq "$reps"); do
    echo "repetition $rep/$reps"
    for vs in $value_sizes; do
        for workload in $workloads; do
            n=${#configs[@]}
            for (( i = 0; i < n; i++ )); do
                read -r -a cfg <<< "${configs[(i + rep) % n]}"
                run "$vs" "$workload" "${cfg[@]}"
            done
        done
    done
done
echo "done: python3 bench/summarize.py --versus rocksdb:$matched $out"
