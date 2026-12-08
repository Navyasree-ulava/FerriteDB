//! Executes one benchmark run: open, preload, time the workload, measure.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use crate::engines::{self, KvEngine};
use crate::metrics::{self, LatencyRecorder};
use crate::report::{EnvInfo, Report, SCHEMA_VERSION};
use crate::rng::Rng;
use crate::workload::{KEY_SIZE, Op, OpGenerator, Workload, make_key};
use crate::{BenchResult, Durability};

/// Parameters of one run.
#[derive(Debug, Clone)]
pub struct RunConfig {
    /// Engine name (see [`engines::available`]).
    pub engine: String,
    /// Workload to run.
    pub workload: Workload,
    /// Keys to preload / size of the key space.
    pub num_keys: u64,
    /// Timed operations. Ignored by `Fillseq`, which always writes `num_keys`.
    pub ops: u64,
    /// Value length in bytes.
    pub value_size: usize,
    /// Durability for timed writes.
    pub durability: Durability,
    /// Seed for the operation generator and value bytes.
    pub seed: u64,
    /// Maximum scan length.
    pub scan_len: usize,
    /// Parent directory for the run's data directory. Should be on the disk
    /// being measured, never a tmpfs.
    pub data_root: PathBuf,
    /// Keep the data directory after the run.
    pub keep_data: bool,
}

/// Random bytes that values are sliced from. Values are incompressible, the
/// worst case for engines that compress; a compressibility knob comes later.
struct ValuePool {
    bytes: Vec<u8>,
    value_size: usize,
}

impl ValuePool {
    const POOL_SIZE: usize = 1 << 20;

    fn new(value_size: usize, seed: u64) -> Self {
        let mut bytes = vec![0u8; Self::POOL_SIZE + value_size];
        Rng::new(seed ^ 0x5eed_5eed).fill(&mut bytes);
        ValuePool { bytes, value_size }
    }

    fn get(&self, rng: &mut Rng) -> &[u8] {
        let off = rng.below(Self::POOL_SIZE as u64) as usize;
        &self.bytes[off..off + self.value_size]
    }
}

#[derive(Default)]
struct Recorders {
    read: LatencyRecorder,
    write: LatencyRecorder,
    scan: LatencyRecorder,
    rmw: LatencyRecorder,
}

/// Runs one benchmark and returns its report.
pub fn run(cfg: &RunConfig) -> BenchResult<Report> {
    if cfg.num_keys == 0 {
        return Err("num_keys must be > 0".into());
    }
    std::fs::create_dir_all(&cfg.data_root)?;
    let dir = tempfile::Builder::new()
        .prefix(&format!("{}-{:?}-", cfg.engine, cfg.workload))
        .tempdir_in(&cfg.data_root)?;

    let engine: Box<dyn KvEngine> = engines::open(&cfg.engine, dir.path(), cfg.durability)?;
    let values = ValuePool::new(cfg.value_size, cfg.seed);
    let mut value_rng = Rng::new(cfg.seed.wrapping_add(1));

    let load_secs = if cfg.workload.needs_preload() {
        let start = Instant::now();
        let mut items = (0..cfg.num_keys).map(|id| {
            let mut k = [0u8; KEY_SIZE];
            make_key(id, &mut k);
            (k.to_vec(), values.get(&mut value_rng).to_vec())
        });
        engine.bulk_load(&mut items)?;
        Some(start.elapsed().as_secs_f64())
    } else {
        None
    };

    let ops = if cfg.workload == Workload::Fillseq {
        cfg.num_keys
    } else {
        cfg.ops
    };
    let mut generator = OpGenerator::new(cfg.workload, cfg.num_keys, cfg.scan_len, cfg.seed);
    let mut rec = Recorders::default();
    let (mut reads_found, mut reads_total, mut user_bytes) = (0u64, 0u64, 0u64);
    let mut key = [0u8; KEY_SIZE];

    let io_before = metrics::io_write_bytes();
    let start = Instant::now();
    for _ in 0..ops {
        let op = generator.next_op();
        match op {
            Op::Read(id) => {
                make_key(id, &mut key);
                let t = Instant::now();
                let found = engine.get(&key)?.is_some();
                rec.read.record(t.elapsed().as_nanos() as u64);
                reads_total += 1;
                reads_found += u64::from(found);
            }
            Op::Write(id) => {
                make_key(id, &mut key);
                let value = values.get(&mut value_rng);
                let t = Instant::now();
                engine.put(&key, value)?;
                rec.write.record(t.elapsed().as_nanos() as u64);
                user_bytes += (KEY_SIZE + value.len()) as u64;
            }
            Op::Scan { start, len } => {
                make_key(start, &mut key);
                let t = Instant::now();
                std::hint::black_box(engine.scan(&key, len)?);
                rec.scan.record(t.elapsed().as_nanos() as u64);
            }
            Op::ReadModifyWrite(id) => {
                make_key(id, &mut key);
                let value = values.get(&mut value_rng);
                let t = Instant::now();
                let found = engine.get(&key)?.is_some();
                engine.put(&key, value)?;
                rec.rmw.record(t.elapsed().as_nanos() as u64);
                reads_total += 1;
                reads_found += u64::from(found);
                user_bytes += (KEY_SIZE + value.len()) as u64;
            }
        }
    }
    let elapsed = start.elapsed().as_secs_f64();

    let flush_start = Instant::now();
    engine.flush()?;
    let final_flush_secs = flush_start.elapsed().as_secs_f64();

    let io_write = match (io_before, metrics::io_write_bytes()) {
        (Some(before), Some(after)) => Some(metrics::IoWriteCounter {
            bytes: after.bytes.saturating_sub(before.bytes),
            source: after.source,
        }),
        _ => None,
    };
    let write_amplification = io_write
        .filter(|io| io.bytes > 0 && user_bytes > 0)
        .map(|io| io.bytes as f64 / user_bytes as f64);
    let disk_bytes = metrics::dir_size_bytes(dir.path())?;
    drop(engine);
    let peak_rss_bytes = metrics::peak_rss_bytes();

    let mut latency = BTreeMap::new();
    let recorders = [
        ("read", &rec.read),
        ("write", &rec.write),
        ("scan", &rec.scan),
        ("rmw", &rec.rmw),
    ];
    for (name, r) in recorders {
        if let Some(s) = r.summary() {
            latency.insert(name, s);
        }
    }

    if cfg.keep_data {
        let kept = dir.keep();
        eprintln!("data kept at {}", kept.display());
    }

    Ok(Report {
        schema_version: SCHEMA_VERSION,
        engine: cfg.engine.clone(),
        workload: cfg.workload,
        num_keys: cfg.num_keys,
        ops,
        key_size: KEY_SIZE,
        value_size: cfg.value_size,
        scan_len: cfg.scan_len,
        durability: cfg.durability,
        seed: cfg.seed,
        load_secs,
        elapsed_secs: elapsed,
        throughput_ops_per_sec: if elapsed > 0.0 {
            ops as f64 / elapsed
        } else {
            0.0
        },
        final_flush_secs,
        latency,
        reads_found,
        reads_total,
        user_bytes_written: user_bytes,
        io_write,
        write_amplification,
        disk_bytes,
        peak_rss_bytes,
        env: EnvInfo::collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(workload: Workload) -> RunConfig {
        RunConfig {
            engine: "btreemap".into(),
            workload,
            num_keys: 2_000,
            ops: 2_000,
            value_size: 32,
            durability: Durability::Buffered,
            seed: 7,
            scan_len: 10,
            data_root: std::env::temp_dir().join("ferrite-bench-tests"),
            keep_data: false,
        }
    }

    #[test]
    fn every_workload_runs_on_reference_engine() {
        for w in [
            Workload::Fillseq,
            Workload::Fillrandom,
            Workload::Overwrite,
            Workload::Readrandom,
            Workload::Scan,
            Workload::YcsbA,
            Workload::YcsbB,
            Workload::YcsbC,
            Workload::YcsbD,
            Workload::YcsbE,
            Workload::YcsbF,
        ] {
            let r = run(&cfg(w)).unwrap();
            assert!(r.ops > 0, "{w:?}");
            assert!(!r.latency.is_empty(), "{w:?}");
        }
    }

    #[test]
    fn reads_of_preloaded_keys_all_hit() {
        let r = run(&cfg(Workload::Readrandom)).unwrap();
        assert_eq!(r.reads_total, 2_000);
        assert_eq!(r.reads_found, r.reads_total);
    }
}
