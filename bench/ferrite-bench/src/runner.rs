//! Executes one benchmark run: open, preload, time the workload, measure.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Barrier, OnceLock};
use std::time::{Duration, Instant};

use crate::engines::{self, KvEngine};
use crate::metrics::{self, LatencyRecorder};
use crate::report::{EngineStats, EnvInfo, Report, SCHEMA_VERSION};
use crate::rng::Rng;
use crate::timeline::{IntervalRecorder, Sample, Timeline};
use crate::workload::{KEY_SIZE, Op, OpGenerator, Workload, make_key, thread_seed};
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
    /// Fraction (0.0 to 1.0) of every value that is a repeating filler
    /// instead of random bytes. 0.0 is fully incompressible.
    pub compressibility: f64,
    /// Durability for timed writes.
    pub durability: Durability,
    /// Seed for the operation generator and value bytes.
    pub seed: u64,
    /// Client threads for the timed phase. Preload is always single-threaded.
    pub threads: usize,
    /// Maximum scan length.
    pub scan_len: usize,
    /// Record a per-interval timeline with intervals of this many ms.
    pub interval_ms: Option<u64>,
    /// Run read-modify-writes as transactions. FerriteDB and ycsb-f only.
    pub txn: bool,
    /// Wait for the engine's background work between the preload and the
    /// timed phase.
    pub settle: bool,
    /// FerriteDB option overrides, from [`engines::parse_ferrite_opts`].
    pub ferrite_opts: BTreeMap<String, String>,
    /// RocksDB option overrides, from [`engines::parse_rocksdb_opts`].
    pub rocksdb_opts: BTreeMap<String, String>,
    /// Parent directory for the run's data directory. Should be on the disk
    /// being measured, never a tmpfs.
    pub data_root: PathBuf,
    /// Keep the data directory after the run.
    pub keep_data: bool,
}

/// The bytes that values are taken from.
///
/// With compressibility 0.0 (the default) the pool is random bytes and a value
/// is a window at a random offset. This is the original construction and must
/// not change, so old results stay comparable. Values are then incompressible,
/// the worst case for engines that compress.
///
/// With compressibility `f` the pool is a list of whole values, each the
/// leading `value_size - round(f * value_size)` random bytes followed by
/// [`FILLER`] repeated to the end of the value. A value is one random record.
struct ValuePool {
    bytes: Vec<u8>,
    value_size: usize,
    /// Number of whole records; 0 selects the random-window layout.
    records: usize,
}

/// Repeating tail of a compressible value.
const FILLER: &[u8; 8] = b"FerriteD";

impl ValuePool {
    const POOL_SIZE: usize = 1 << 20;

    fn new(value_size: usize, seed: u64, compressibility: f64) -> Self {
        if compressibility <= 0.0 {
            let mut bytes = vec![0u8; Self::POOL_SIZE + value_size];
            Rng::new(seed ^ 0x5eed_5eed).fill(&mut bytes);
            return ValuePool {
                bytes,
                value_size,
                records: 0,
            };
        }
        let records = (Self::POOL_SIZE / value_size.max(1)).max(1);
        let tail = ((compressibility * value_size as f64).round() as usize).min(value_size);
        let head = value_size - tail;
        let mut rng = Rng::new(seed ^ 0x5eed_5eed);
        let mut bytes = vec![0u8; records * value_size];
        for rec in bytes.chunks_mut(value_size.max(1)) {
            rng.fill(&mut rec[..head]);
            for (i, b) in rec[head..].iter_mut().enumerate() {
                *b = FILLER[i % FILLER.len()];
            }
        }
        ValuePool {
            bytes,
            value_size,
            records,
        }
    }

    fn get(&self, rng: &mut Rng) -> &[u8] {
        if self.records > 0 {
            let off = rng.below(self.records as u64) as usize * self.value_size;
            return &self.bytes[off..off + self.value_size];
        }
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

/// What one thread measured; merged across threads after the timed phase.
#[derive(Default)]
struct Totals {
    rec: Recorders,
    reads_found: u64,
    reads_total: u64,
    user_bytes: u64,
    aborts: u64,
    /// Per-interval buckets, with `--interval-ms`.
    intervals: Option<IntervalRecorder>,
}

impl Totals {
    fn merge(&mut self, other: &Totals) {
        self.rec.read.merge(&other.rec.read);
        self.rec.write.merge(&other.rec.write);
        self.rec.scan.merge(&other.rec.scan);
        self.rec.rmw.merge(&other.rec.rmw);
        self.reads_found += other.reads_found;
        self.reads_total += other.reads_total;
        self.user_bytes += other.user_bytes;
        self.aborts += other.aborts;
        if let (Some(a), Some(b)) = (&mut self.intervals, &other.intervals) {
            a.merge(b);
        }
    }
}

/// Files an operation in the interval timeline, if there is one. The
/// operation completed `ns` after `start`.
#[inline]
fn note(
    intervals: &mut Option<IntervalRecorder>,
    origin: Instant,
    start: Instant,
    ns: u64,
    write: bool,
) {
    if let Some(iv) = intervals {
        let done = start.saturating_duration_since(origin).as_nanos() as u64 + ns;
        iv.record(done, write.then_some(ns));
    }
}

/// Sets a flag when dropped, so the sampler stops even if a client panics.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Reads the engine's counters once per interval until `done`, starting when
/// the timed phase is released. Returns the origin reading, then one per
/// interval end, then a last one when `done` is set. Empty for engines
/// without counters. Only reads cheap counters, so it never delays writers.
fn sample_engine(
    engine: &dyn KvEngine,
    origin: &OnceLock<Instant>,
    done: &AtomicBool,
    interval: Duration,
) -> Vec<Sample> {
    let take = || {
        engine.stats_snapshot().map(|s| Sample {
            l0_files: s.files.first().copied().unwrap_or(0) as u64,
            stall_micros: s.stall_micros,
        })
    };
    let origin = loop {
        if let Some(o) = origin.get() {
            break *o;
        }
        if done.load(Ordering::Relaxed) {
            return Vec::new();
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    let Some(first) = take() else {
        return Vec::new();
    };
    let mut samples = vec![first];
    for k in 1u32.. {
        let target = origin + interval * k;
        while !done.load(Ordering::Relaxed) {
            let now = Instant::now();
            if now >= target {
                break;
            }
            std::thread::sleep((target - now).min(Duration::from_millis(5)));
        }
        let last = done.load(Ordering::Relaxed);
        samples.extend(take());
        if last {
            break;
        }
    }
    samples
}

/// One client thread's share of the timed phase.
struct Client {
    ops: u64,
    generator: OpGenerator,
    value_rng: Rng,
    totals: Totals,
}

impl Client {
    /// Issues this thread's operations, stopping early if another thread failed.
    fn run(
        &mut self,
        engine: &dyn KvEngine,
        values: &ValuePool,
        txn: bool,
        failed: &AtomicBool,
        origin: Instant,
    ) -> BenchResult<()> {
        // Counters live on this thread's stack while it runs, so threads do
        // not write to neighbouring `Client`s in the shared Vec.
        let mut t = std::mem::take(&mut self.totals);
        let mut key = [0u8; KEY_SIZE];
        for _ in 0..self.ops {
            if failed.load(Ordering::Relaxed) {
                break;
            }
            match self.generator.next_op() {
                Op::Read(id) => {
                    make_key(id, &mut key);
                    let start = Instant::now();
                    let found = engine.get(&key)?.is_some();
                    let ns = start.elapsed().as_nanos() as u64;
                    t.rec.read.record(ns);
                    note(&mut t.intervals, origin, start, ns, false);
                    t.reads_total += 1;
                    t.reads_found += u64::from(found);
                }
                Op::Write(id) => {
                    make_key(id, &mut key);
                    let value = values.get(&mut self.value_rng);
                    let start = Instant::now();
                    engine.put(&key, value)?;
                    let ns = start.elapsed().as_nanos() as u64;
                    t.rec.write.record(ns);
                    note(&mut t.intervals, origin, start, ns, true);
                    t.user_bytes += (KEY_SIZE + value.len()) as u64;
                }
                Op::Scan { start: from, len } => {
                    make_key(from, &mut key);
                    let start = Instant::now();
                    std::hint::black_box(engine.scan(&key, len)?);
                    let ns = start.elapsed().as_nanos() as u64;
                    t.rec.scan.record(ns);
                    note(&mut t.intervals, origin, start, ns, false);
                }
                // Without `txn` this is not atomic: another thread may write
                // the key between the read and the write.
                Op::ReadModifyWrite(id) => {
                    make_key(id, &mut key);
                    let value = values.get(&mut self.value_rng);
                    let start = Instant::now();
                    let found = if txn {
                        let (found, aborts) = engine.read_modify_write_txn(&key, value)?;
                        t.aborts += aborts;
                        found
                    } else {
                        let found = engine.get(&key)?.is_some();
                        engine.put(&key, value)?;
                        found
                    };
                    let ns = start.elapsed().as_nanos() as u64;
                    t.rec.rmw.record(ns);
                    note(&mut t.intervals, origin, start, ns, true);
                    t.reads_total += 1;
                    t.reads_found += u64::from(found);
                    t.user_bytes += (KEY_SIZE + value.len()) as u64;
                }
            }
        }
        self.totals = t;
        Ok(())
    }
}

/// Runs one benchmark and returns its report.
pub fn run(cfg: &RunConfig) -> BenchResult<Report> {
    run_with(cfg, |dir| {
        engines::open_with(
            &cfg.engine,
            dir,
            cfg.durability,
            &cfg.ferrite_opts,
            &cfg.rocksdb_opts,
        )
    })
}

fn run_with(
    cfg: &RunConfig,
    open: impl FnOnce(&Path) -> BenchResult<Box<dyn KvEngine>>,
) -> BenchResult<Report> {
    if cfg.num_keys == 0 {
        return Err("num_keys must be > 0".into());
    }
    if cfg.threads == 0 {
        return Err("threads must be > 0".into());
    }
    if !(0.0..=1.0).contains(&cfg.compressibility) {
        return Err(format!(
            "--compressibility must be between 0.0 and 1.0, got {}",
            cfg.compressibility
        )
        .into());
    }
    if cfg.interval_ms == Some(0) {
        return Err("--interval-ms must be > 0".into());
    }
    if cfg.txn {
        if cfg.engine != "ferritedb" {
            return Err(format!(
                "--txn is only supported by the ferritedb engine, not {:?}",
                cfg.engine
            )
            .into());
        }
        if cfg.workload != Workload::YcsbF {
            return Err(format!(
                "--txn is only supported by the ycsb-f workload, not {:?}",
                cfg.workload
            )
            .into());
        }
    }
    std::fs::create_dir_all(&cfg.data_root)?;
    let dir = tempfile::Builder::new()
        .prefix(&format!("{}-{:?}-", cfg.engine, cfg.workload))
        .tempdir_in(&cfg.data_root)?;

    let engine: Box<dyn KvEngine> = open(dir.path())?;
    let values = ValuePool::new(cfg.value_size, cfg.seed, cfg.compressibility);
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

    if cfg.settle {
        engine.settle()?;
    }

    let ops = if cfg.workload == Workload::Fillseq {
        cfg.num_keys
    } else {
        cfg.ops
    };
    let generator = OpGenerator::new(cfg.workload, cfg.num_keys, cfg.scan_len, cfg.seed);
    let threads = cfg.threads;
    let mut clients: Vec<Client> = (0..threads)
        .map(|t| Client {
            ops: ops / threads as u64 + u64::from((t as u64) < ops % threads as u64),
            generator: generator.for_thread(cfg.seed, t, threads),
            // Thread 0 continues the stream the preload drew from.
            value_rng: if t == 0 {
                value_rng.clone()
            } else {
                Rng::new(thread_seed(cfg.seed.wrapping_add(1), t, threads))
            },
            totals: Totals {
                intervals: cfg.interval_ms.map(IntervalRecorder::new),
                ..Totals::default()
            },
        })
        .collect();

    // Both stats snapshots are taken outside the timed window.
    let stats_before = engine.stats_snapshot();
    let io_before = metrics::io_write_bytes();
    let barrier = Barrier::new(threads);
    let failed = AtomicBool::new(false);
    let origin = OnceLock::new();
    let timed = |client: &mut Client| -> BenchResult<(Instant, Instant)> {
        barrier.wait();
        // One shared time zero for the timeline, set by the first thread out.
        let zero = *origin.get_or_init(Instant::now);
        let start = Instant::now();
        let result = client.run(engine.as_ref(), &values, cfg.txn, &failed, zero);
        let end = Instant::now();
        if result.is_err() {
            failed.store(true, Ordering::Relaxed);
        }
        result.map(|()| (start, end))
    };
    let done = AtomicBool::new(false);
    let (spans, samples) = std::thread::scope(|scope| {
        let guard = SetOnDrop(&done);
        let sampler = cfg.interval_ms.map(|ms| {
            let (engine, origin, done) = (engine.as_ref(), &origin, &done);
            scope.spawn(move || sample_engine(engine, origin, done, Duration::from_millis(ms)))
        });
        let (first, rest) = clients.split_first_mut().expect("threads > 0");
        let handles: Vec<_> = rest
            .iter_mut()
            .map(|client| scope.spawn(|| timed(client)))
            .collect();
        // Thread 0 is the calling thread, so one thread spawns nothing.
        let mut spans = vec![timed(first)];
        for handle in handles {
            spans.push(
                handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            );
        }
        drop(guard);
        let samples = sampler
            .map(|h| h.join().expect("sampler thread"))
            .unwrap_or_default();
        (spans.into_iter().collect::<BenchResult<Vec<_>>>(), samples)
    });
    let spans = spans?;
    // Before the final flush, which is not part of the timed phase.
    let engine_stats = stats_before
        .zip(engine.stats_snapshot())
        .map(|(start, end)| EngineStats::between(start, end));
    // From the barrier release (the first thread out of it) until the last
    // thread finishes.
    let released = spans.iter().map(|s| s.0).min().expect("threads > 0");
    let finished = spans.iter().map(|s| s.1).max().expect("threads > 0");
    let elapsed = finished.duration_since(released).as_secs_f64();

    let mut totals = Totals {
        intervals: cfg.interval_ms.map(IntervalRecorder::new),
        ..Totals::default()
    };
    for client in &clients {
        totals.merge(&client.totals);
    }
    let Totals {
        rec,
        reads_found,
        reads_total,
        user_bytes,
        aborts,
        intervals,
    } = totals;
    let timeline = intervals
        .zip(cfg.interval_ms)
        .map(|(rec, ms)| Timeline::build(ms, &rec, &samples));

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
        compressibility: cfg.compressibility,
        scan_len: cfg.scan_len,
        durability: cfg.durability,
        seed: cfg.seed,
        threads: cfg.threads,
        txn: cfg.txn,
        settle: cfg.settle,
        ferrite_opts: cfg.ferrite_opts.clone(),
        rocksdb_opts: cfg.rocksdb_opts.clone(),
        aborts,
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
        engine_stats,
        timeline,
        env: EnvInfo::collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hash of the first four default values (size 100, seed 42), recorded
    /// from the default path, which is the pre-knob construction unchanged.
    const PINNED_DEFAULT_HASH: u64 = 4108227466672928086;

    fn cfg(workload: Workload) -> RunConfig {
        RunConfig {
            engine: "btreemap".into(),
            workload,
            num_keys: 2_000,
            ops: 2_000,
            value_size: 32,
            compressibility: 0.0,
            durability: Durability::Buffered,
            seed: 7,
            threads: 1,
            scan_len: 10,
            interval_ms: None,
            txn: false,
            settle: false,
            ferrite_opts: BTreeMap::new(),
            rocksdb_opts: BTreeMap::new(),
            data_root: std::env::temp_dir().join("ferrite-bench-tests"),
            keep_data: false,
        }
    }

    #[test]
    fn every_workload_runs_on_reference_engine() {
        for w in ALL {
            let r = run(&cfg(w)).unwrap();
            assert!(r.ops > 0, "{w:?}");
            assert!(!r.latency.is_empty(), "{w:?}");
        }
    }

    #[test]
    fn every_workload_runs_on_four_threads() {
        for w in ALL {
            // Neither count divides by 4, so the remainder split is exercised.
            let c = RunConfig {
                threads: 4,
                num_keys: 2_003,
                ops: 2_001,
                ..cfg(w)
            };
            let r = run(&c).unwrap();
            let want = if w == Workload::Fillseq { 2_003 } else { 2_001 };
            assert_eq!(r.threads, 4);
            assert_eq!(r.ops, want, "{w:?}");
            let timed: u64 = r.latency.values().map(|l| l.count).sum();
            assert_eq!(timed, want, "{w:?}");
            assert_eq!(r.reads_found, r.reads_total, "{w:?}");
        }
    }

    #[test]
    fn interval_timeline_end_to_end_on_btreemap() {
        for threads in [1, 3] {
            let c = RunConfig {
                interval_ms: Some(1),
                threads,
                ..cfg(Workload::Fillrandom)
            };
            let r = run(&c).unwrap();
            let t = r.timeline.expect("timeline requested");
            assert_eq!(t.interval_ms, 1);
            assert_eq!(t.ops.iter().sum::<u64>(), 2_000);
            assert_eq!(t.ops.len(), t.write_p99_us.len());
            assert_eq!(t.ops.len(), t.write_max_us.len());
            // btreemap exposes no counters.
            assert!(t.l0_files.is_empty() && t.stall_micros.is_empty());
        }
        let c = RunConfig {
            engine: "ferritedb".into(),
            interval_ms: Some(1),
            ..cfg(Workload::Fillrandom)
        };
        let t = run(&c).unwrap().timeline.unwrap();
        assert_eq!(t.l0_files.len(), t.ops.len());
        assert_eq!(t.stall_micros.len(), t.ops.len());
        let off = run(&cfg(Workload::Fillrandom)).unwrap();
        assert!(off.timeline.is_none());
        let v = serde_json::to_value(&off).unwrap();
        assert!(v.get("timeline").is_none());
        let zero = RunConfig {
            interval_ms: Some(0),
            ..cfg(Workload::Fillrandom)
        };
        assert!(run(&zero).is_err());
    }

    #[test]
    fn zero_threads_is_an_error() {
        let c = RunConfig {
            threads: 0,
            ..cfg(Workload::Fillseq)
        };
        assert!(run(&c).is_err());
    }

    #[test]
    fn txn_runs_ycsb_f_on_ferritedb() {
        let c = RunConfig {
            engine: "ferritedb".into(),
            threads: 4,
            txn: true,
            ..cfg(Workload::YcsbF)
        };
        let r = run(&c).unwrap();
        assert!(r.txn);
        let timed: u64 = r.latency.values().map(|l| l.count).sum();
        assert_eq!(timed, 2_000, "retries are not separate operations");
        assert_eq!(r.reads_found, r.reads_total);
    }

    #[test]
    fn txn_rejects_other_engines_and_workloads() {
        let c = RunConfig {
            txn: true,
            ..cfg(Workload::YcsbF)
        };
        let e = run(&c).unwrap_err().to_string();
        assert!(e.contains("ferritedb engine"), "{e}");
        let c = RunConfig {
            engine: "ferritedb".into(),
            txn: true,
            ..cfg(Workload::YcsbA)
        };
        let e = run(&c).unwrap_err().to_string();
        assert!(e.contains("ycsb-f workload"), "{e}");
    }

    #[test]
    fn ferritedb_reports_cache_activity_on_flushed_data() {
        let c = RunConfig {
            engine: "ferritedb".into(),
            ..cfg(Workload::Readrandom)
        };
        let stats = run(&c).unwrap().engine_stats.unwrap();
        assert!(stats.block_cache_hits > 0, "{stats:?}");
        assert!(stats.block_cache_misses > 0, "{stats:?}");
        assert!(stats.files_start.iter().sum::<usize>() > 0, "{stats:?}");
        assert!(stats.tables_searched.iter().sum::<u64>() > 0, "{stats:?}");
    }

    #[test]
    fn settle_and_ferrite_opts_are_recorded() {
        let c = RunConfig {
            engine: "ferritedb".into(),
            settle: true,
            ferrite_opts: BTreeMap::from([("block_cache_bytes".into(), "0".into())]),
            ..cfg(Workload::Readrandom)
        };
        let r = run(&c).unwrap();
        let json = serde_json::to_value(&r).unwrap();
        assert_eq!(json["settle"], true);
        assert_eq!(json["ferrite_opts"]["block_cache_bytes"], "0");
        assert_eq!(r.engine_stats.unwrap().block_cache_hits, 0);

        let json = serde_json::to_value(run(&cfg(Workload::Readrandom)).unwrap()).unwrap();
        assert!(json.get("settle").is_none());
        assert!(json.get("ferrite_opts").is_none());
    }

    #[test]
    fn ferrite_opts_reject_other_engines() {
        let c = RunConfig {
            ferrite_opts: BTreeMap::from([("block_cache_bytes".into(), "0".into())]),
            ..cfg(Workload::Readrandom)
        };
        let e = run(&c).unwrap_err().to_string();
        assert!(e.contains("ferritedb engine"), "{e}");
    }

    #[test]
    fn rocksdb_opts_reject_other_engines() {
        let c = RunConfig {
            rocksdb_opts: BTreeMap::from([("enable_blob_files".into(), "true".into())]),
            ..cfg(Workload::Readrandom)
        };
        let e = run(&c).unwrap_err().to_string();
        assert!(e.contains("rocksdb engine"), "{e}");
    }

    #[test]
    fn engines_without_stats_report_none() {
        let r = run(&cfg(Workload::Readrandom)).unwrap();
        assert!(r.engine_stats.is_none());
    }

    type Map = BTreeMap<Vec<u8>, Vec<u8>>;

    /// Hashes every call the runner makes, including key and value bytes.
    struct Tracing {
        map: std::sync::Mutex<(Map, u64)>,
        out: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl Tracing {
        fn note(&self, tag: u8, a: &[u8], b: &[u8]) {
            let mut g = self.map.lock().unwrap();
            let mut h = g.1;
            for &x in [tag].iter().chain(a).chain(b) {
                h = (h ^ u64::from(x)).wrapping_mul(0x0000_0100_0000_01b3);
            }
            g.1 = h;
            self.out.store(h, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl KvEngine for Tracing {
        fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
            self.note(1, key, value);
            self.map
                .lock()
                .unwrap()
                .0
                .insert(key.to_vec(), value.to_vec());
            Ok(())
        }
        fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
            self.note(2, key, &[]);
            Ok(self.map.lock().unwrap().0.get(key).cloned())
        }
        fn delete(&self, _: &[u8]) -> BenchResult<()> {
            unreachable!("no workload deletes")
        }
        fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
            self.note(3, start, &(limit as u64).to_le_bytes());
            Ok(0)
        }
        fn flush(&self) -> BenchResult<()> {
            Ok(())
        }
    }

    /// The hashes were recorded from the single-threaded harness that produced
    /// the schema-1 results. If this fails, new single-threaded results are no
    /// longer comparable with the published ones.
    #[test]
    fn one_thread_issues_the_same_calls_as_the_schema_1_harness() {
        let got: Vec<u64> = ALL
            .iter()
            .map(|&w| {
                let out = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
                let engine = Tracing {
                    map: std::sync::Mutex::new((BTreeMap::new(), 0xcbf2_9ce4_8422_2325)),
                    out: out.clone(),
                };
                run_with(&cfg(w), |_| Ok(Box::new(engine))).unwrap();
                out.load(std::sync::atomic::Ordering::Relaxed)
            })
            .collect();
        assert_eq!(got, GOLDEN, "{got:#018x?}");
    }

    const GOLDEN: [u64; 11] = [
        0x58ce_752f_f896_01a1,
        0x1545_1eae_49b1_8146,
        0xadf8_a365_90af_ca8e,
        0x1d8a_4e3c_7590_8fe2,
        0xef25_1f37_78d2_ed6e,
        0x2daf_3a1a_a52e_04b8,
        0x037c_d3a1_f517_8e8d,
        0x4f79_e701_1e76_22d9,
        0x42dc_8ff6_74f3_fd2a,
        0x0c44_e0c0_d192_8e9a,
        0x476e_f2df_780a_4252,
    ];

    const ALL: [Workload; 11] = [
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
    ];

    #[test]
    fn reads_of_preloaded_keys_all_hit() {
        let r = run(&cfg(Workload::Readrandom)).unwrap();
        assert_eq!(r.reads_total, 2_000);
        assert_eq!(r.reads_found, r.reads_total);
    }

    /// FNV-1a over bytes, to pin value contents without storing them.
    fn hash(bytes: &[u8]) -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| {
            (h ^ b as u64).wrapping_mul(0x0000_0100_0000_01b3)
        })
    }

    #[test]
    fn default_values_are_unchanged() {
        let pool = ValuePool::new(100, 42, 0.0);
        let mut rng = Rng::new(43);
        let mut all = Vec::new();
        for _ in 0..4 {
            all.extend_from_slice(pool.get(&mut rng));
        }
        assert_eq!(hash(&all), PINNED_DEFAULT_HASH);
    }

    #[test]
    fn requested_fraction_is_a_repeated_tail() {
        let pool = ValuePool::new(100, 42, 0.25);
        let mut rng = Rng::new(43);
        let a = pool.get(&mut rng).to_vec();
        let b = pool.get(&mut rng).to_vec();
        for v in [&a, &b] {
            assert_eq!(v.len(), 100);
            for (i, &x) in v[75..].iter().enumerate() {
                assert_eq!(x, FILLER[i % FILLER.len()]);
            }
            // The head is random: not all one repeating pattern.
            assert!(v[..75].windows(2).any(|w| w[0] != w[1]));
        }
        assert_ne!(a[..75], b[..75]);
        // Same seed, same bytes.
        let again = ValuePool::new(100, 42, 0.25);
        assert_eq!(again.get(&mut Rng::new(43)), &a[..]);
        // 1.0 is all filler, and larger-than-pool values still work.
        assert!(
            ValuePool::new(10, 1, 1.0)
                .get(&mut rng)
                .iter()
                .all(|&x| FILLER.contains(&x))
        );
        assert_eq!(ValuePool::new(3 << 20, 1, 0.5).get(&mut rng).len(), 3 << 20);
    }

    #[test]
    fn compressibility_out_of_range_is_rejected() {
        for bad in [-0.1, 1.5, f64::NAN] {
            let c = RunConfig {
                compressibility: bad,
                ..cfg(Workload::Fillseq)
            };
            let err = run(&c).unwrap_err().to_string();
            assert!(err.contains("--compressibility"), "{err}");
        }
    }

    #[test]
    fn compressibility_reaches_the_report() {
        let c = RunConfig {
            compressibility: 0.5,
            ..cfg(Workload::Fillseq)
        };
        let v = serde_json::to_value(run(&c).unwrap()).unwrap();
        assert_eq!(v["compressibility"], 0.5);
        let v = serde_json::to_value(run(&cfg(Workload::Fillseq)).unwrap()).unwrap();
        assert!(v.get("compressibility").is_none());
    }
}
