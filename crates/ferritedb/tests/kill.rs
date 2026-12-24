//! Process-kill crash loop on a real disk.
//!
//! The test re-runs its own binary as a child process. The child opens a
//! database and writes to it from several threads, printing an
//! acknowledgement after each write returns; the parent kills it at a random
//! moment, reopens the directory and checks what was recovered:
//!
//! * every acknowledged write is present (both `Sync` and `Buffered` writes
//!   survive a process kill);
//! * each thread's recovered writes are a gap-free prefix of what it wrote,
//!   with at most one unacknowledged write (the one in flight) at the end;
//! * the two keys of a batch are both present or both absent;
//! * there are no unknown keys or wrong values;
//! * what an earlier recovery returned is exactly what later ones return.
//!
//! Ignored by default. Environment variables: `FERRITE_KILL_ITERS`,
//! `FERRITE_KILL_SEED`, `FERRITE_KILL_BLOB=1` to run with key-value
//! separation on, and `FERRITE_KILL_SUBCOMPACTIONS=n` to split compactions
//! into up to `n` parallel key ranges. See `docs/TESTING.md`.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ferritedb::{Db, Durability, Error, Options, WriteBatch};

const TEST_NAME: &str = "acknowledged_writes_survive_process_kills";

const CHILD_DIR: &str = "FERRITE_KILL_CHILD";
const CHILD_ROUND: &str = "FERRITE_KILL_CHILD_ROUND";
const CHILD_SEED: &str = "FERRITE_KILL_CHILD_SEED";

/// With `FERRITE_KILL_BLOB=1`, values of at least this many bytes go to blob
/// files. Values are 18 to 97 bytes, so both kinds are written.
const BLOB_THRESHOLD: usize = 58;

const THREADS: usize = 4;
/// Children run against one directory before starting over with a fresh one.
const ROUNDS_PER_DIR: usize = 5;
const MIN_DELAY_MS: u64 = 10;
const MAX_DELAY_MS: u64 = 300;

fn options() -> Options {
    let mut opts = Options::default();
    opts.write_buffer_size = 16 * 1024;
    opts.block_size = 1024;
    opts.level0_file_compaction_trigger = 2;
    opts.max_bytes_for_level_base = 64 * 1024;
    opts.level_size_multiplier = 4;
    opts.target_file_size = 16 * 1024;
    opts.max_open_tables = 16;
    opts.block_cache_bytes = 64 * 1024;
    opts.max_subcompactions = subcompactions();
    if blobs_enabled() {
        opts.blob_value_threshold = Some(BLOB_THRESHOLD);
        // Relocate often, so kills also land in blob garbage collection.
        opts.blob_gc_age_cutoff = 0.5;
    }
    opts
}

/// Children inherit the variable from the parent.
fn blobs_enabled() -> bool {
    env_u64("FERRITE_KILL_BLOB").is_some_and(|v| v != 0)
}

/// Also inherited; 1, no splitting, if unset.
fn subcompactions() -> usize {
    env_u64("FERRITE_KILL_SUBCOMPACTIONS").unwrap_or(1) as usize
}

/// splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn env_u64(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    let v = v.trim();
    let parsed = match v.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => v.parse(),
    };
    Some(parsed.unwrap_or_else(|_| panic!("{name}={v:?} is not a number")))
}

fn key(round: usize, thread: usize, i: usize, side: char) -> String {
    format!("r{round:02}/t{thread}/{i:09}/{side}")
}

/// Derived from the key, so damaged or misplaced values are noticed.
fn value(key: &str) -> Vec<u8> {
    let mut v = key.as_bytes().to_vec();
    let pad = if blobs_enabled() {
        // Keys are nearly identical in shape, so their byte sum varies too
        // little to cross the blob threshold; an FNV-1a hash spreads the
        // lengths over the whole 0..80 range.
        let h = v.iter().fold(0xcbf2_9ce4_8422_2325_u64, |h, &b| {
            (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
        });
        (h >> 32) as usize % 80
    } else {
        v.iter().map(|&b| b as usize).sum::<usize>() % 80
    };
    v.extend((0..pad).map(|j| b'A' + (j % 26) as u8));
    v
}

#[test]
#[ignore = "spawns and kills processes in a loop; see docs/TESTING.md"]
fn acknowledged_writes_survive_process_kills() {
    match std::env::var_os(CHILD_DIR) {
        Some(dir) => child(PathBuf::from(dir)),
        None => parent(),
    }
}

// ---------------------------------------------------------------------------
// Child: write until killed
// ---------------------------------------------------------------------------

fn child(dir: PathBuf) -> ! {
    // The parent holds the other end of stdin and never writes to it, so EOF
    // means the parent is gone, however it died. Do not outlive it.
    std::thread::spawn(|| {
        let _ = std::io::stdin().read_to_end(&mut Vec::new());
        std::process::exit(2);
    });

    let round = env_u64(CHILD_ROUND).unwrap() as usize;
    let seed = env_u64(CHILD_SEED).unwrap();
    let db = Db::open(&dir, options()).unwrap_or_else(|e| fail(format!("open: {e}")));
    // The test harness may have left a partial line on stdout.
    say("\nready\n");

    std::thread::scope(|s| {
        if subcompactions() > 1 {
            // Lets the parent check that kills land on split compactions.
            s.spawn(|| {
                while db.stats().subcompactions == 0 {
                    std::thread::sleep(Duration::from_millis(5));
                }
                say("split\n");
            });
        }
        for t in 0..THREADS {
            let db = &db;
            s.spawn(move || {
                let mut rng = Rng(seed ^ (t as u64 + 1).wrapping_mul(0xD6E8_FEB8_6659_FD93));
                for i in 0.. {
                    let mut batch = WriteBatch::new();
                    for side in ['a', 'b'] {
                        let k = key(round, t, i, side);
                        batch.put(&k, value(&k));
                    }
                    let durability = if rng.next() % 100 < 15 {
                        Durability::Sync
                    } else {
                        Durability::Buffered
                    };
                    if let Err(e) = db.write_with(&batch, durability) {
                        fail(format!("thread {t}, write {i}: {e}"));
                    }
                    say(&format!("ack {t} {i}\n"));
                }
            });
        }
    });
    unreachable!("writers only stop when the process does")
}

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    if out
        .write_all(line.as_bytes())
        .and_then(|()| out.flush())
        .is_err()
    {
        std::process::exit(2);
    }
}

/// Ends the whole child: a panic would only end one writer thread.
fn fail(message: String) -> ! {
    eprintln!("kill-test child failed: {message}");
    std::process::exit(3);
}

// ---------------------------------------------------------------------------
// Parent: spawn, kill, reopen, verify
// ---------------------------------------------------------------------------

/// Kills and reaps the child when dropped, so a failed assertion cannot leave
/// it running.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// On failure, prints how to re-run and keeps the database for inspection.
struct FailureGuard {
    seed: u64,
    iters: usize,
    iteration: usize,
    dir: Option<tempfile::TempDir>,
}

impl Drop for FailureGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "failed at iteration {}; re-run with FERRITE_KILL_SEED={} FERRITE_KILL_ITERS={}{} \
                 FERRITE_KILL_SUBCOMPACTIONS={}",
                self.iteration,
                self.seed,
                self.iters,
                if blobs_enabled() {
                    " FERRITE_KILL_BLOB=1"
                } else {
                    ""
                },
                subcompactions()
            );
            if let Some(dir) = self.dir.take() {
                eprintln!("database kept at {}", dir.keep().display());
            }
        }
    }
}

fn parent() {
    let seed = env_u64("FERRITE_KILL_SEED").unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64)
    });
    let iters = env_u64("FERRITE_KILL_ITERS").unwrap_or(25).max(1) as usize;
    let mut guard = FailureGuard {
        seed,
        iters,
        iteration: 0,
        dir: None,
    };
    let mut rng = Rng(seed);
    let started = Instant::now();

    // recovered[round][thread]: batches found by the first recovery after
    // that round, which every later recovery must reproduce.
    let mut recovered: Vec<[usize; THREADS]> = Vec::new();
    let (mut acked, mut iters_with_acks, mut iters_with_compacted_data) = (0, 0, 0);
    let (mut iters_with_blob_files, mut iters_with_splits) = (0, 0);
    let blobs = blobs_enabled();

    for iteration in 0..iters {
        guard.iteration = iteration;
        if iteration % ROUNDS_PER_DIR == 0 {
            if let Some(old) = guard.dir.take() {
                old.close().expect("remove temp dir");
            }
            guard.dir = Some(tempfile::tempdir().unwrap());
            recovered.clear();
        }
        let dir = guard.dir.as_ref().unwrap().path().to_path_buf();
        let round = recovered.len();
        let delay = MIN_DELAY_MS + rng.next() % (MAX_DELAY_MS - MIN_DELAY_MS + 1);

        let (acks, split) = run_and_kill(&dir, round, rng.next(), Duration::from_millis(delay));
        iters_with_splits += usize::from(split);
        let round_acked: usize = acks.iter().sum();
        acked += round_acked;
        iters_with_acks += usize::from(round_acked > 0);

        let db = reopen(&dir);
        let found = recovered_counts(&db, round);
        for (r, earlier) in recovered.iter().enumerate() {
            assert_eq!(
                &found[r], earlier,
                "round {r} changed after it had been recovered"
            );
        }
        for (t, (&got, &ack)) in found[round].iter().zip(&acks).enumerate() {
            assert!(
                got >= ack,
                "round {round}, thread {t}: {ack} writes acknowledged, only {got} recovered"
            );
            assert!(
                got <= ack + 1,
                "round {round}, thread {t}: {got} writes recovered, but with {ack} acknowledged \
                 at most one more can have been started"
            );
        }
        recovered.push(found[round]);
        let stats = db.stats();
        iters_with_compacted_data += usize::from(stats.levels[1..].iter().any(|l| l.files > 0));
        iters_with_blob_files += usize::from(stats.blob_files > 0);
        if blobs {
            // The scan above checked every value; both paths must be in it.
            let lengths = || {
                db.scan::<&[u8]>(..)
                    .expect("scan")
                    .map(|item| item.expect("scan item").1.len())
            };
            assert!(
                iteration > 0 || acked < 500 || lengths().any(|n| n < BLOB_THRESHOLD),
                "no value below the blob threshold"
            );
            assert!(
                iteration > 0 || acked < 500 || lengths().any(|n| n >= BLOB_THRESHOLD),
                "no value at or above the blob threshold"
            );
        } else {
            assert_eq!(stats.blob_files, 0);
        }
    }

    if let Some(dir) = guard.dir.take() {
        dir.close().expect("remove temp dir");
    }
    println!(
        "{iters} kills, {acked} acknowledged writes checked, {iters_with_acks} iterations with \
         acknowledgements, {iters_with_compacted_data} with tables below L0, \
         {iters_with_blob_files} with blob files, {iters_with_splits} with split \
         compactions, seed {seed}, {:.1?}",
        started.elapsed()
    );
    assert!(
        iters_with_acks * 4 >= iters * 3,
        "only {iters_with_acks} of {iters} children acknowledged a write before being killed"
    );
    assert!(
        iters < 25 || iters_with_compacted_data > 0,
        "no recovered database had tables below L0: the workload is too small to compact"
    );
    assert!(
        !blobs || iters < 25 || iters_with_blob_files > 0,
        "FERRITE_KILL_BLOB is set, but no recovered database had blob files"
    );
    assert!(
        subcompactions() <= 1 || iters < 25 || iters_with_splits > 0,
        "FERRITE_KILL_SUBCOMPACTIONS is set, but no child split a compaction"
    );
}

/// Runs one child for `delay` after it is ready, kills it, and returns how
/// many writes each of its threads acknowledged, and whether it finished a
/// split compaction.
fn run_and_kill(dir: &Path, round: usize, seed: u64, delay: Duration) -> ([usize; THREADS], bool) {
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST_NAME, "--ignored", "--nocapture"])
            .env(CHILD_DIR, dir)
            .env(CHILD_ROUND, round.to_string())
            .env(CHILD_SEED, seed.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn child"),
    );
    let (ready_tx, ready_rx) = mpsc::channel();
    let stdout = child.0.stdout.take().unwrap();
    let reader: JoinHandle<([usize; THREADS], bool)> = std::thread::spawn(move || {
        let mut stdout = BufReader::new(stdout);
        let (mut acks, mut split) = ([0; THREADS], false);
        let mut line = String::new();
        loop {
            line.clear();
            if stdout.read_line(&mut line).expect("read child stdout") == 0 {
                return (acks, split);
            }
            // A line cut short by the kill is not an acknowledgement.
            let Some(text) = line.strip_suffix('\n') else {
                continue;
            };
            if text == "ready" {
                let _ = ready_tx.send(());
            } else if text == "split" {
                split = true;
            } else if let Some(ack) = text.strip_prefix("ack ") {
                let (t, i) = ack.split_once(' ').expect("malformed ack");
                let (t, i): (usize, usize) = (t.parse().unwrap(), i.parse().unwrap());
                assert_eq!(i, acks[t], "thread {t} acknowledged out of order");
                acks[t] += 1;
            }
        }
    });

    if let Err(e) = ready_rx.recv_timeout(Duration::from_secs(60)) {
        let status = child.0.try_wait();
        panic!("child never became ready ({e}), status {status:?}");
    }
    std::thread::sleep(delay);
    if let Some(status) = child.0.try_wait().unwrap() {
        panic!("child exited on its own before it was killed: {status}");
    }
    child.0.kill().expect("kill child");
    child.0.wait().expect("reap child");
    // The pipe still holds whatever the child printed before it died.
    reader.join().expect("ack reader panicked")
}

fn reopen(dir: &Path) -> Db {
    // Windows can take a moment to release a dead process's file lock.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match Db::open(dir, options()) {
            Ok(db) => return db,
            Err(Error::Locked(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("reopen failed: {e}"),
        }
    }
}

/// Scans the database and returns the number of batches present for each
/// round up to `round` and each thread, after checking that they form
/// gap-free prefixes of whole batches with the right values.
fn recovered_counts(db: &Db, round: usize) -> Vec<[usize; THREADS]> {
    let mut counts = vec![[0usize; THREADS]; round + 1];
    let mut items = db.scan::<&[u8]>(..).expect("scan");
    // Keys sort by round, thread, index and side, so the only key that may
    // come next in a (round, thread) is determined by the ones before it.
    let mut open_pair: Option<String> = None;
    for item in &mut items {
        let (k, v) = item.expect("scan item");
        let k = String::from_utf8(k).unwrap_or_else(|e| panic!("unknown key {e:?}"));
        assert_eq!(v, value(&k), "wrong value for {k}");
        if let Some(expected) = open_pair.take() {
            assert_eq!(k, expected, "torn batch or unknown key");
            continue;
        }
        let parsed = (|| {
            let mut parts = k.strip_prefix('r')?.split('/');
            let r: usize = parts.next()?.parse().ok()?;
            let t: usize = parts.next()?.strip_prefix('t')?.parse().ok()?;
            (r <= round && t < THREADS).then_some((r, t))
        })();
        let Some((r, t)) = parsed else {
            panic!("unknown key {k}");
        };
        let i = counts[r][t];
        assert_eq!(
            k,
            key(r, t, i, 'a'),
            "gap, torn batch or unknown key in round {r}, thread {t}"
        );
        counts[r][t] += 1;
        open_pair = Some(key(r, t, i, 'b'));
    }
    assert_eq!(open_pair, None, "torn batch at the end of the database");
    counts
}
