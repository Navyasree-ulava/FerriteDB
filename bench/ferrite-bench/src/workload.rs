//! Workload definitions and key distributions.
//!
//! The micro workloads follow RocksDB's `db_bench` naming; the macro
//! workloads are the YCSB core workloads A-F (Cooper et al., SoCC 2010) with
//! YCSB's default request distributions.

use crate::rng::{Rng, fnv1a64};

/// Width of every generated key. Keys are zero-padded decimal ids, so byte
/// order equals numeric order and sequential ids are sequential keys.
pub const KEY_SIZE: usize = 16;

/// The workloads the harness can run.
#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Workload {
    /// Insert `num_keys` keys in ascending order into an empty store.
    Fillseq,
    /// Insert `ops` uniformly random keys (with repeats) into an empty store.
    Fillrandom,
    /// Preload, then overwrite `ops` uniformly random existing keys.
    Overwrite,
    /// Preload, then `ops` point reads of uniformly random existing keys.
    Readrandom,
    /// Preload, then `ops` range scans of `scan_len` keys from random starts.
    Scan,
    /// YCSB A: 50% read, 50% update, Zipfian keys.
    YcsbA,
    /// YCSB B: 95% read, 5% update, Zipfian keys.
    YcsbB,
    /// YCSB C: 100% read, Zipfian keys.
    YcsbC,
    /// YCSB D: 95% read of recently inserted keys, 5% insert.
    YcsbD,
    /// YCSB E: 95% short scans (Zipfian start, uniform length), 5% insert.
    YcsbE,
    /// YCSB F: 50% read, 50% read-modify-write, Zipfian keys.
    YcsbF,
    /// 80% overwrite, 20% read, uniform keys: reads while compaction is
    /// behind. Not a YCSB or db_bench workload.
    ReadWhileWriting,
}

impl Workload {
    /// Whether the store is bulk-loaded with `num_keys` keys before timing.
    pub fn needs_preload(self) -> bool {
        !matches!(self, Workload::Fillseq | Workload::Fillrandom)
    }
}

/// One operation the runner executes and times.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Op {
    /// Point read of key id.
    Read(u64),
    /// Write (insert or update) of key id.
    Write(u64),
    /// Range scan of up to `len` keys starting at key id.
    Scan {
        /// First key id.
        start: u64,
        /// Maximum number of keys to visit.
        len: usize,
    },
    /// Read key id, then write it back with a new value.
    ReadModifyWrite(u64),
}

/// Encodes a key id as a fixed-width key.
pub fn make_key(id: u64, out: &mut [u8; KEY_SIZE]) {
    // Writes digits right to left; avoids a `format!` allocation per op.
    let mut v = id;
    for slot in out.iter_mut().rev() {
        *slot = b'0' + (v % 10) as u8;
        v /= 10;
    }
}

/// Zipfian generator over `[0, n)` (Gray et al., "Quickly generating
/// billion-record synthetic databases", SIGMOD 1994), as used by YCSB.
///
/// Rank 0 is the most popular item. Setup is O(n) to compute zeta(n).
#[derive(Clone, Debug)]
pub struct Zipfian {
    n: u64,
    theta: f64,
    alpha: f64,
    zeta_n: f64,
    eta: f64,
}

impl Zipfian {
    /// YCSB's default skew.
    pub const YCSB_THETA: f64 = 0.99;

    /// Creates a generator over `n` items with skew `theta` (0 < theta < 1).
    pub fn new(n: u64, theta: f64) -> Self {
        assert!(n >= 2, "Zipfian needs at least two items");
        assert!(theta > 0.0 && theta < 1.0, "theta must be in (0, 1)");
        let zeta = |count: u64| {
            (1..=count)
                .map(|i| 1.0 / (i as f64).powf(theta))
                .sum::<f64>()
        };
        let zeta_n = zeta(n);
        let zeta_2 = zeta(2);
        let alpha = 1.0 / (1.0 - theta);
        let eta = (1.0 - (2.0 / n as f64).powf(1.0 - theta)) / (1.0 - zeta_2 / zeta_n);
        Zipfian {
            n,
            theta,
            alpha,
            zeta_n,
            eta,
        }
    }

    /// Draws a rank in `[0, n)`.
    pub fn next(&self, rng: &mut Rng) -> u64 {
        let u = rng.next_f64();
        let uz = u * self.zeta_n;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5f64.powf(self.theta) {
            return 1;
        }
        let rank = (self.n as f64 * (self.eta * u - self.eta + 1.0).powf(self.alpha)) as u64;
        rank.min(self.n - 1)
    }
}

/// Produces the timed operation sequence for a workload.
#[derive(Debug)]
pub struct OpGenerator {
    workload: Workload,
    rng: Rng,
    num_keys: u64,
    scan_len: usize,
    zipf: Option<Zipfian>,
    /// This generator's index, in `0..threads`.
    thread: u64,
    /// Number of generators sharing the workload. New keys are strided by
    /// this, so no two generators insert the same id.
    threads: u64,
    /// Keys this generator has inserted (YCSB D/E).
    inserted: u64,
    /// Position for `Fillseq`.
    seq: u64,
}

/// Seed for one thread's random stream. Thread 0 uses `seed` itself, so a
/// single-threaded run keeps the sequence it has always had.
pub fn thread_seed(seed: u64, thread: usize, threads: usize) -> u64 {
    if thread == 0 {
        seed
    } else {
        seed ^ fnv1a64(fnv1a64(thread as u64) ^ threads as u64)
    }
}

impl OpGenerator {
    /// Creates a generator. `num_keys` is the preloaded key count (or the key
    /// space for fill workloads).
    pub fn new(workload: Workload, num_keys: u64, scan_len: usize, seed: u64) -> Self {
        let zipf = matches!(
            workload,
            Workload::YcsbA
                | Workload::YcsbB
                | Workload::YcsbC
                | Workload::YcsbD
                | Workload::YcsbE
                | Workload::YcsbF
        )
        .then(|| Zipfian::new(num_keys.max(2), Zipfian::YCSB_THETA));
        OpGenerator {
            workload,
            rng: Rng::new(seed),
            num_keys,
            scan_len: scan_len.max(1),
            zipf,
            thread: 0,
            threads: 1,
            inserted: 0,
            seq: 0,
        }
    }

    /// The generator for thread `thread` of `threads`, derived from a
    /// generator made by [`new`](Self::new) with the run's `seed`. The
    /// Zipfian is cloned, because building one is O(num_keys).
    ///
    /// Thread 0 of 1 produces exactly the sequence of `self`.
    pub fn for_thread(&self, seed: u64, thread: usize, threads: usize) -> Self {
        assert!(thread < threads);
        OpGenerator {
            workload: self.workload,
            rng: Rng::new(thread_seed(seed, thread, threads)),
            num_keys: self.num_keys,
            scan_len: self.scan_len,
            zipf: self.zipf.clone(),
            thread: thread as u64,
            threads: threads as u64,
            inserted: 0,
            seq: 0,
        }
    }

    /// Zipfian key id among the preloaded keys, scrambled so the hot keys
    /// are spread across the key space instead of clustered at id 0.
    fn zipf_key(&mut self) -> u64 {
        let zipf = self
            .zipf
            .as_ref()
            .expect("zipf configured for YCSB workloads");
        fnv1a64(zipf.next(&mut self.rng)) % self.num_keys
    }

    /// YCSB "latest" distribution: Zipfian over recency, newest most popular.
    ///
    /// Recency is over the preloaded keys plus this generator's own inserts.
    /// Other threads' inserts may not have happened yet, so they are never
    /// read and every read hits.
    fn latest_key(&mut self) -> u64 {
        let zipf = self
            .zipf
            .as_ref()
            .expect("zipf configured for YCSB workloads");
        let back = zipf.next(&mut self.rng);
        let index = (self.num_keys + self.inserted - 1).saturating_sub(back);
        if index < self.num_keys {
            index
        } else {
            self.inserted_id(index - self.num_keys)
        }
    }

    /// Id of this generator's `i`-th insert.
    fn inserted_id(&self, i: u64) -> u64 {
        self.num_keys + self.thread + i * self.threads
    }

    fn uniform_key(&mut self) -> u64 {
        self.rng.below(self.num_keys)
    }

    fn insert_key(&mut self) -> u64 {
        let id = self.inserted_id(self.inserted);
        self.inserted += 1;
        id
    }

    /// The next operation.
    pub fn next_op(&mut self) -> Op {
        let roll = self.rng.below(100);
        match self.workload {
            Workload::Fillseq => {
                let id = self.thread + self.seq * self.threads;
                self.seq += 1;
                Op::Write(id)
            }
            Workload::Fillrandom | Workload::Overwrite => Op::Write(self.uniform_key()),
            Workload::Readrandom => Op::Read(self.uniform_key()),
            Workload::Scan => Op::Scan {
                start: self.uniform_key(),
                len: self.scan_len,
            },
            Workload::YcsbA if roll < 50 => Op::Read(self.zipf_key()),
            Workload::YcsbA => Op::Write(self.zipf_key()),
            Workload::YcsbB if roll < 95 => Op::Read(self.zipf_key()),
            Workload::YcsbB => Op::Write(self.zipf_key()),
            Workload::YcsbC => Op::Read(self.zipf_key()),
            Workload::YcsbD if roll < 95 => Op::Read(self.latest_key()),
            Workload::YcsbD => Op::Write(self.insert_key()),
            Workload::YcsbE if roll < 95 => {
                let start = self.zipf_key();
                let len = 1 + self.rng.below(self.scan_len as u64) as usize;
                Op::Scan { start, len }
            }
            Workload::YcsbE => Op::Write(self.insert_key()),
            Workload::YcsbF if roll < 50 => Op::Read(self.zipf_key()),
            Workload::YcsbF => Op::ReadModifyWrite(self.zipf_key()),
            Workload::ReadWhileWriting if roll < 20 => Op::Read(self.uniform_key()),
            Workload::ReadWhileWriting => Op::Write(self.uniform_key()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_fixed_width_and_ordered() {
        let mut a = [0u8; KEY_SIZE];
        let mut b = [0u8; KEY_SIZE];
        make_key(9, &mut a);
        make_key(10, &mut b);
        assert_eq!(&a, b"0000000000000009");
        assert!(a < b);
    }

    #[test]
    fn zipfian_is_skewed_and_in_range() {
        let z = Zipfian::new(1000, Zipfian::YCSB_THETA);
        let mut rng = Rng::new(42);
        let mut counts = vec![0u32; 1000];
        for _ in 0..100_000 {
            counts[z.next(&mut rng) as usize] += 1;
        }
        // With theta=0.99 over 1000 items rank 0 gets roughly 13% of draws.
        assert!(counts[0] > 10_000, "rank 0 drew {}", counts[0]);
        assert!(counts[0] > counts[10] && counts[10] > counts[500]);
    }

    #[test]
    fn generator_is_reproducible() {
        let ops = |seed| {
            let mut g = OpGenerator::new(Workload::YcsbA, 10_000, 100, seed);
            (0..100).map(|_| g.next_op()).collect::<Vec<_>>()
        };
        assert_eq!(ops(1), ops(1));
        assert_ne!(ops(1), ops(2));
    }

    #[test]
    fn ycsb_d_reads_recent_keys() {
        let mut g = OpGenerator::new(Workload::YcsbD, 10_000, 100, 5);
        for _ in 0..1000 {
            match g.next_op() {
                Op::Read(id) => assert!(id < 10_000 + g.inserted),
                Op::Write(id) => assert!(id >= 10_000),
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn thread_zero_of_one_matches_the_plain_generator() {
        let base = OpGenerator::new(Workload::YcsbD, 10_000, 100, 9);
        let mut split = base.for_thread(9, 0, 1);
        let mut plain = base;
        for _ in 0..10_000 {
            assert_eq!(split.next_op(), plain.next_op());
        }
    }

    #[test]
    fn inserts_are_disjoint_and_latest_reads_exist() {
        for w in [Workload::YcsbD, Workload::YcsbE] {
            let base = OpGenerator::new(w, 1_000, 10, 3);
            let mut all = std::collections::HashSet::new();
            for t in 0..4 {
                let mut g = base.for_thread(3, t, 4);
                let mut own = std::collections::HashSet::new();
                for _ in 0..20_000 {
                    match g.next_op() {
                        Op::Write(id) => {
                            assert!(id >= 1_000 && all.insert(id), "{w:?}: {id}");
                            own.insert(id);
                        }
                        Op::Read(id) => assert!(id < 1_000 || own.contains(&id), "{id}"),
                        Op::Scan { start, .. } => assert!(start < 1_000),
                        other => panic!("unexpected {other:?}"),
                    }
                }
                assert!(!own.is_empty());
            }
        }
    }

    #[test]
    fn fillseq_threads_cover_every_key_once() {
        let base = OpGenerator::new(Workload::Fillseq, 103, 1, 0);
        let mut ids = Vec::new();
        for t in 0..4usize {
            let mut g = base.for_thread(0, t, 4);
            for _ in 0..(103 / 4 + usize::from(t < 103 % 4)) {
                match g.next_op() {
                    Op::Write(id) => ids.push(id),
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, (0..103).collect::<Vec<_>>());
    }

    #[test]
    fn fillseq_is_sequential() {
        let mut g = OpGenerator::new(Workload::Fillseq, 3, 1, 0);
        assert_eq!(
            (0..3).map(|_| g.next_op()).collect::<Vec<_>>(),
            vec![Op::Write(0), Op::Write(1), Op::Write(2)]
        );
    }
}
