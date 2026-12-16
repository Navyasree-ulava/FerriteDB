//! Concurrent memtable inserts within a write group, under many threads.
//!
//! Each test runs with `concurrent_memtable_writes` on and off; with it on,
//! it also checks that some groups really did insert concurrently.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ferrite_core::fs::{FileSystem, MemFs};

use crate::{Db, Durability, Options, WriteBatch};

const DIR: &str = "/db";
const WRITERS: usize = 8;

fn opts(concurrent: bool) -> Options {
    Options {
        concurrent_memtable_writes: concurrent,
        // Small, so flushes and compactions run during the test.
        write_buffer_size: 16 * 1024,
        ..Options::default()
    }
}

fn open(fs: &Arc<MemFs>, opts: Options) -> Db {
    Db::open_with_fs(Arc::clone(fs) as Arc<dyn FileSystem>, DIR, opts).unwrap()
}

fn check_grouping(db: &Db, concurrent: bool) {
    let groups = db.inner.concurrent_groups.load(Ordering::SeqCst);
    if concurrent {
        assert!(groups > 0, "no group inserted concurrently");
    } else {
        assert_eq!(groups, 0);
    }
}

/// Values are fixed width, so they compare as numbers.
fn value(n: usize) -> String {
    format!("{n:08}")
}

fn parse(v: Option<Vec<u8>>) -> usize {
    v.map_or(0, |v| String::from_utf8(v).unwrap().parse().unwrap())
}

const PAIRS_PER_WRITER: usize = 4;

fn pair_keys(t: usize, p: usize) -> (String, String) {
    (format!("a-{t}-{p}"), format!("b-{t}-{p}"))
}

/// Each batch sets `a` and `b` of one pair to the same value, increasing
/// per writer. Readers must never see the two differ in one snapshot, and
/// two point reads in a row must never go back in time.
fn paired_batches_are_atomic(concurrent: bool) {
    const BATCHES: usize = 1500;
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, opts(concurrent));
    let writing = AtomicBool::new(true);
    std::thread::scope(|s| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|t| {
                let db = &db;
                s.spawn(move || {
                    for n in 1..=BATCHES {
                        let (a, b) = pair_keys(t, n % PAIRS_PER_WRITER);
                        let mut batch = WriteBatch::new();
                        batch.put(&a, value(n)).put(&b, value(n));
                        let durability = match n % 3 {
                            0 => Durability::Sync,
                            1 => Durability::Buffered,
                            _ => Durability::None,
                        };
                        db.write_with(&batch, durability).unwrap();
                    }
                })
            })
            .collect();
        let scanner = s.spawn(|| {
            let mut scans = 0;
            while writing.load(Ordering::SeqCst) || scans == 0 {
                let all: Vec<_> = db.scan::<&str>(..).unwrap().map(Result::unwrap).collect();
                let (a, b) = all.split_at(all.partition_point(|(k, _)| k.starts_with(b"a-")));
                assert_eq!(a.len(), b.len(), "a pair is half present");
                for ((ka, va), (kb, vb)) in a.iter().zip(b) {
                    assert_eq!(ka[1..], kb[1..]);
                    assert_eq!(va, vb, "torn pair {}", String::from_utf8_lossy(ka));
                }
                scans += 1;
            }
            scans
        });
        let getter = s.spawn(|| {
            let mut i = 0;
            while writing.load(Ordering::SeqCst) {
                let (t, p) = (i % WRITERS, (i / WRITERS) % PAIRS_PER_WRITER);
                let (a, b) = pair_keys(t, p);
                // Written together, so whichever is read second is at least
                // as new as the first.
                let first_b = parse(db.get(&b).unwrap());
                let then_a = parse(db.get(&a).unwrap());
                assert!(then_a >= first_b, "{a}: {then_a} after {b}: {first_b}");
                let first_a = parse(db.get(&a).unwrap());
                let then_b = parse(db.get(&b).unwrap());
                assert!(then_b >= first_a, "{b}: {then_b} after {a}: {first_a}");
                i += 1;
            }
        });
        for w in writers {
            w.join().unwrap();
        }
        writing.store(false, Ordering::SeqCst);
        assert!(scanner.join().unwrap() > 0);
        getter.join().unwrap();
    });
    for t in 0..WRITERS {
        for p in 0..PAIRS_PER_WRITER {
            let (a, b) = pair_keys(t, p);
            let last = (1..=BATCHES)
                .rev()
                .find(|n| n % PAIRS_PER_WRITER == p)
                .unwrap();
            assert_eq!(parse(db.get(&a).unwrap()), last);
            assert_eq!(parse(db.get(&b).unwrap()), last);
        }
    }
    assert!(db.num_table_files() > 0, "no flush ran");
    check_grouping(&db, concurrent);
}

#[test]
fn paired_batches_are_atomic_with_concurrent_inserts() {
    paired_batches_are_atomic(true);
}

#[test]
fn paired_batches_are_atomic_without_concurrent_inserts() {
    paired_batches_are_atomic(false);
}

/// Writers own disjoint keys and overwrite them with increasing values; the
/// final contents must match the model (last write wins), before and after
/// a flush and reopen.
fn matches_model(durability: Durability, concurrent: bool) {
    const KEYS_PER_WRITER: usize = 50;
    const WRITES: usize = 800;
    let fs = Arc::new(MemFs::new());
    let mut model = std::collections::BTreeMap::new();
    {
        let db = open(&fs, opts(concurrent));
        std::thread::scope(|s| {
            for t in 0..WRITERS {
                let db = &db;
                s.spawn(move || {
                    for n in 1..=WRITES {
                        let mut batch = WriteBatch::new();
                        // Batches of one to three entries; deletes too.
                        for j in 0..=(n % 3) {
                            let key = format!("k-{t}-{:03}", (n + j * 7) % KEYS_PER_WRITER);
                            if (n + j) % 11 == 0 {
                                batch.delete(&key);
                            } else {
                                batch.put(&key, value(n * 10 + j));
                            }
                        }
                        db.write_with(&batch, durability).unwrap();
                    }
                });
            }
        });
        for t in 0..WRITERS {
            for n in 1..=WRITES {
                for j in 0..=(n % 3) {
                    let key = format!("k-{t}-{:03}", (n + j * 7) % KEYS_PER_WRITER);
                    let v = ((n + j) % 11 != 0).then(|| value(n * 10 + j).into_bytes());
                    model.insert(key.into_bytes(), v);
                }
            }
        }
        let want: Vec<_> = model
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.clone()?)))
            .collect();
        let got: Vec<_> = db.scan::<&str>(..).unwrap().map(Result::unwrap).collect();
        assert!(got == want, "contents differ from the model");
        for (k, v) in &model {
            assert_eq!(&db.get(k).unwrap(), v);
        }
        check_grouping(&db, concurrent);
        db.flush().unwrap();
    }
    let db = open(&fs, opts(concurrent));
    for (k, v) in &model {
        assert_eq!(&db.get(k).unwrap(), v, "after reopen");
    }
}

#[test]
fn many_writers_match_the_model_buffered() {
    matches_model(Durability::Buffered, true);
    matches_model(Durability::Buffered, false);
}

#[test]
fn many_writers_match_the_model_unlogged() {
    matches_model(Durability::None, true);
    matches_model(Durability::None, false);
}

#[test]
fn many_writers_match_the_model_synced() {
    matches_model(Durability::Sync, true);
    matches_model(Durability::Sync, false);
}
