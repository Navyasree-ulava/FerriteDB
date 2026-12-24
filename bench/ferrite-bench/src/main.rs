//! `ferrite-bench`: run one engine on one workload and report the results.
//!
//! Run each engine in its own process (one invocation per engine/workload),
//! so peak-RSS numbers are not polluted by an earlier run.

use std::io::Write;
use std::path::PathBuf;

use clap::Parser;
use ferrite_bench::runner::{self, RunConfig};
use ferrite_bench::workload::Workload;
use ferrite_bench::{BenchResult, Durability, engines};

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// Starts heap profiling. The profile is written when the guard is dropped.
#[cfg(feature = "dhat-heap")]
fn start_heap_profiler(cli: &Cli) -> BenchResult<dhat::Profiler> {
    if cli.json_out.is_some() {
        return Err("--json-out is not allowed in a dhat-heap build: \
                    profiled timings are not benchmark results"
            .into());
    }
    let dir = std::path::Path::new("bench-data").join("dhat");
    std::fs::create_dir_all(&dir)?;
    eprintln!("dhat-heap build: timings below are NOT benchmark results");
    Ok(dhat::Profiler::builder()
        .file_name(dir.join(format!("{}-{:?}.json", cli.engine, cli.workload)))
        // The default of 10 frames often stops short of the calling code.
        .trim_backtraces(Some(32))
        .build())
}

#[derive(Debug, Parser)]
#[command(version, about = "Reproducible key-value engine benchmarks")]
struct Cli {
    /// Engine to benchmark (see --list-engines).
    #[arg(long, default_value = "btreemap")]
    engine: String,

    /// Workload to run.
    #[arg(long, value_enum, default_value = "fillrandom")]
    workload: Workload,

    /// Keys to preload, or the key space for fill workloads.
    #[arg(short = 'n', long, default_value_t = 1_000_000)]
    num_keys: u64,

    /// Timed operations (defaults to --num-keys).
    #[arg(long)]
    ops: Option<u64>,

    /// Value size in bytes.
    #[arg(long, default_value_t = 100)]
    value_size: usize,

    /// Fraction (0.0 to 1.0) of each value that is a repeating filler, the
    /// rest random. 0.0 gives incompressible values.
    #[arg(long, default_value_t = 0.0)]
    compressibility: f64,

    /// Durability for timed writes.
    #[arg(long, value_enum, default_value = "sync")]
    durability: Durability,

    /// Seed for the operation sequence and value bytes.
    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Client threads for the timed phase. Operations are split evenly.
    #[arg(long, default_value_t = 1)]
    threads: usize,

    /// Run each read-modify-write in a transaction, retrying on conflict
    /// (ferritedb with ycsb-f only).
    #[arg(long)]
    txn: bool,

    /// Wait for the engine's background work to finish after the preload,
    /// before the timed phase (currently only ferritedb does anything).
    #[arg(long)]
    settle: bool,

    /// Override a FerriteDB option, as key=value (repeatable). Keys:
    /// concurrent_memtable_writes, block_cache_bytes, write_buffer_size,
    /// max_subcompactions, compression, blob_value_threshold,
    /// blob_gc_age_cutoff, blob_gc_force_threshold.
    #[arg(long = "ferrite-opt", value_name = "KEY=VALUE")]
    ferrite_opts: Vec<String>,

    /// Override a RocksDB option, as key=value (repeatable; rocksdb engine
    /// only). Keys: enable_blob_files, min_blob_size, enable_blob_gc,
    /// blob_gc_age_cutoff.
    #[arg(long = "rocksdb-opt", value_name = "KEY=VALUE")]
    rocksdb_opts: Vec<String>,

    /// Record a per-interval timeline of N-millisecond intervals (ops, write
    /// p99 and max, and for FerriteDB L0 files and stall time) in the report.
    /// Off by default; the report is unchanged without it.
    #[arg(long, value_name = "N")]
    interval_ms: Option<u64>,

    /// Maximum keys per scan.
    #[arg(long, default_value_t = 100)]
    scan_len: usize,

    /// Where to create the data directory. Use the disk you mean to measure;
    /// avoid tmpfs-backed paths such as /tmp on many Linux systems.
    #[arg(long, default_value = "bench-data")]
    data_dir: PathBuf,

    /// Append the JSON report as one line to this file.
    #[arg(long)]
    json_out: Option<PathBuf>,

    /// Keep the data directory after the run.
    #[arg(long)]
    keep_data: bool,

    /// List compiled-in engines and exit.
    #[arg(long)]
    list_engines: bool,
}

fn main() -> BenchResult<()> {
    let cli = Cli::parse();

    if cli.list_engines {
        for e in engines::available() {
            println!("{:<10} {}", e.name, e.description);
        }
        return Ok(());
    }

    #[cfg(feature = "dhat-heap")]
    let _profiler = start_heap_profiler(&cli)?;

    let cfg = RunConfig {
        engine: cli.engine,
        workload: cli.workload,
        num_keys: cli.num_keys,
        ops: cli.ops.unwrap_or(cli.num_keys),
        value_size: cli.value_size,
        compressibility: cli.compressibility,
        durability: cli.durability,
        seed: cli.seed,
        threads: cli.threads,
        scan_len: cli.scan_len,
        txn: cli.txn,
        interval_ms: cli.interval_ms,
        settle: cli.settle,
        ferrite_opts: engines::parse_ferrite_opts(&cli.ferrite_opts)?,
        rocksdb_opts: engines::parse_rocksdb_opts(&cli.rocksdb_opts)?,
        data_root: cli.data_dir,
        keep_data: cli.keep_data,
    };
    let report = runner::run(&cfg)?;
    print!("{}", report.to_text());

    if let Some(path) = cli.json_out {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        writeln!(f, "{}", serde_json::to_string(&report)?)?;
        eprintln!("appended JSON report to {}", path.display());
    }
    Ok(())
}
