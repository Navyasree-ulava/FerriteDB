//! Unit tests for `Db`: write path, reads, flush, scans and recovery.
//! The randomized model, crash and corruption suites live in
//! `crates/ferritedb/tests`.

use std::path::Path;
use std::sync::Arc;

use ferrite_core::Error;
use ferrite_core::fs::{CrashMode, FileSystem, MemFs};

use crate::{Db, Durability, Options, WriteBatch};

const DIR: &str = "/db";

fn open(fs: &Arc<MemFs>, opts: Options) -> Db {
    Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, DIR, opts).unwrap()
}

fn small_buffer() -> Options {
    Options {
        write_buffer_size: 4 * 1024,
        ..Options::default()
    }
}

fn scan_all(db: &Db) -> Vec<(Vec<u8>, Vec<u8>)> {
    db.scan::<&[u8]>(..)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn put_get_delete_overwrite() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, Options::default());
    assert_eq!(db.get("a").unwrap(), None);
    db.put("a", "1").unwrap();
    db.put("b", "2").unwrap();
    db.put("a", "3").unwrap();
    assert_eq!(db.get("a").unwrap().as_deref(), Some(&b"3"[..]));
    db.delete("b").unwrap();
    assert_eq!(db.get("b").unwrap(), None);
    db.delete("missing").unwrap();
    db.put("empty", "").unwrap();
    assert_eq!(db.get("empty").unwrap(), Some(vec![]));
}

#[test]
fn batches_apply_in_order() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, Options::default());
    let mut b = WriteBatch::new();
    b.put("k", "v1").put("k", "v2").delete("x").put("y", "1");
    db.write(&b).unwrap();
    db.write(&WriteBatch::new()).unwrap();
    assert_eq!(db.get("k").unwrap().as_deref(), Some(&b"v2"[..]));
    assert_eq!(scan_all(&db).len(), 2);
}

#[test]
fn reads_see_flushed_tables_and_tombstones_shadow_them() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, Options::default());
    db.put("a", "old").unwrap();
    db.put("b", "keep").unwrap();
    db.flush().unwrap();
    assert_eq!(db.num_table_files(), 1);
    db.delete("a").unwrap();
    db.put("c", "new").unwrap();
    assert_eq!(
        db.get("a").unwrap(),
        None,
        "memtable tombstone hides table value"
    );
    assert_eq!(db.get("b").unwrap().as_deref(), Some(&b"keep"[..]));
    db.flush().unwrap();
    assert_eq!(db.num_table_files(), 2);
    assert_eq!(
        db.get("a").unwrap(),
        None,
        "newer L0 tombstone hides older table"
    );
    assert_eq!(db.get("zzz").unwrap(), None);
    db.flush().unwrap(); // empty memtable: no new table
    assert_eq!(db.num_table_files(), 2);
}

#[test]
fn small_write_buffer_flushes_automatically() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, small_buffer());
    for i in 0..2000u32 {
        db.put(format!("key{i:05}"), format!("value{i}")).unwrap();
    }
    // Count the bytes flushed, not the files: compaction merges files in the
    // background, so how many are left depends on timing.
    db.wait_for_compactions().unwrap();
    let flushed = db.stats().levels[0].bytes_written;
    assert!(flushed > 20_000, "flushed only {flushed} bytes");
    for i in (0..2000u32).step_by(37) {
        assert_eq!(
            db.get(format!("key{i:05}")).unwrap(),
            Some(format!("value{i}").into_bytes())
        );
    }
    assert_eq!(scan_all(&db).len(), 2000);
}

#[test]
fn scan_merges_sources_and_respects_bounds() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, Options::default());
    for k in ["a", "b", "c", "d"] {
        db.put(k, "t1").unwrap();
    }
    db.flush().unwrap();
    db.put("b", "t2").unwrap();
    db.delete("c").unwrap();
    db.put("e", "t2").unwrap();

    let keys = |r: Vec<(Vec<u8>, Vec<u8>)>| {
        r.into_iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    String::from_utf8(k).unwrap(),
                    String::from_utf8(v).unwrap()
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(scan_all(&db)), ["a=t1", "b=t2", "d=t1", "e=t2"]);
    let r: Vec<_> = db.scan("b".."e").unwrap().map(Result::unwrap).collect();
    assert_eq!(keys(r), ["b=t2", "d=t1"]);
    let r: Vec<_> = db.scan("b"..="e").unwrap().map(Result::unwrap).collect();
    assert_eq!(keys(r), ["b=t2", "d=t1", "e=t2"]);
    use std::ops::Bound::{Excluded, Unbounded};
    let r: Vec<_> = db
        .scan::<&str>((Excluded("b"), Unbounded))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(keys(r), ["d=t1", "e=t2"]);
}

#[test]
fn scan_is_a_snapshot() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, small_buffer());
    db.put("a", "1").unwrap();
    db.put("b", "1").unwrap();
    let it = db.scan::<&str>(..).unwrap();
    db.put("a", "2").unwrap();
    db.delete("b").unwrap();
    db.put("c", "2").unwrap();
    for i in 0..500u32 {
        db.put(format!("z{i:04}"), [0u8; 64]).unwrap(); // force flushes mid-scan
    }
    let got: Vec<_> = it.map(Result::unwrap).collect();
    assert_eq!(
        got,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"1".to_vec())
        ]
    );
}

#[test]
fn reopen_recovers_wal_and_tables() {
    let fs = Arc::new(MemFs::new());
    {
        let db = open(&fs, small_buffer());
        for i in 0..1000u32 {
            db.put(format!("k{i:04}"), format!("v{i}")).unwrap();
        }
        db.delete("k0005").unwrap();
        db.put("tail", "in-wal-only").unwrap();
    }
    for _ in 0..2 {
        let db = open(&fs, small_buffer());
        assert_eq!(
            db.get("tail").unwrap().as_deref(),
            Some(&b"in-wal-only"[..])
        );
        assert_eq!(db.get("k0005").unwrap(), None);
        assert_eq!(db.get("k0999").unwrap().as_deref(), Some(&b"v999"[..]));
        assert_eq!(scan_all(&db).len(), 1000);
        // New writes after recovery get fresh sequence numbers and win.
        db.put("k0001", "updated").unwrap();
        assert_eq!(db.get("k0001").unwrap().as_deref(), Some(&b"updated"[..]));
    }
}

#[test]
fn obsolete_files_are_removed() {
    let fs = Arc::new(MemFs::new());
    {
        let db = open(&fs, small_buffer());
        for i in 0..1000u32 {
            db.put(format!("k{i:04}"), "v").unwrap();
        }
    }
    let _db = open(&fs, Options::default());
    let names = fs.list_dir(Path::new(DIR)).unwrap();
    let logs = names.iter().filter(|n| n.ends_with(".log")).count();
    let manifests = names.iter().filter(|n| n.starts_with("MANIFEST")).count();
    assert_eq!(logs, 1, "{names:?}");
    assert_eq!(manifests, 1, "{names:?}");
    assert!(!names.iter().any(|n| n.ends_with(".tmp")), "{names:?}");
}

#[test]
fn sync_writes_survive_crash() {
    let fs = Arc::new(MemFs::new());
    {
        let db = open(
            &fs,
            Options {
                durability: Durability::Sync,
                ..small_buffer()
            },
        );
        for i in 0..300u32 {
            db.put(format!("k{i:04}"), format!("v{i}")).unwrap();
        }
        fs.crash(CrashMode::DropUnsynced);
    }
    let db = open(&fs, Options::default());
    assert_eq!(scan_all(&db).len(), 300);
}

#[test]
fn unsynced_writes_lose_only_a_suffix() {
    let fs = Arc::new(MemFs::new());
    {
        let db = open(
            &fs,
            Options {
                durability: Durability::Buffered,
                ..small_buffer()
            },
        );
        for i in 0..300u32 {
            db.put(format!("k{i:04}"), "v").unwrap();
        }
        fs.crash(CrashMode::DropUnsynced);
    }
    let db = open(&fs, Options::default());
    let keys: Vec<Vec<u8>> = scan_all(&db).into_iter().map(|e| e.0).collect();
    let expected: Vec<Vec<u8>> = (0..keys.len() as u32)
        .map(|i| format!("k{i:04}").into_bytes())
        .collect();
    assert_eq!(
        keys, expected,
        "recovered state must be a prefix of the writes"
    );
}

#[test]
fn second_open_is_locked_and_missing_db_is_rejected() {
    let fs = Arc::new(MemFs::new());
    let _db = open(&fs, Options::default());
    let err =
        Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, DIR, Options::default()).unwrap_err();
    assert!(matches!(err, Error::Locked(_)), "{err:?}");

    let opts = Options {
        create_if_missing: false,
        ..Options::default()
    };
    assert!(Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, "/other", opts).is_err());
    let opts = Options {
        error_if_exists: true,
        ..Options::default()
    };
    drop(_db);
    assert!(Db::open_with_fs(fs as Arc<dyn FileSystem>, DIR, opts).is_err());
}

#[test]
fn concurrent_readers_with_one_writer() {
    let fs = Arc::new(MemFs::new());
    let db = Arc::new(open(&fs, small_buffer()));
    std::thread::scope(|s| {
        let w = db.clone();
        s.spawn(move || {
            for i in 0..3000u32 {
                w.put(format!("k{:04}", i % 500), i.to_le_bytes()).unwrap();
            }
        });
        for _ in 0..3 {
            let r = db.clone();
            s.spawn(move || {
                for _ in 0..50 {
                    let entries = scan_all(&r);
                    assert!(
                        entries.windows(2).all(|w| w[0].0 < w[1].0),
                        "sorted, unique keys"
                    );
                    let _ = r.get("k0042").unwrap();
                }
            });
        }
    });
    assert_eq!(scan_all(&db).len(), 500);
}

fn tiny_levels() -> Options {
    Options {
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 8 * 1024,
        level_size_multiplier: 2,
        target_file_size: 4 * 1024,
        block_size: 512,
        ..small_buffer()
    }
}

fn table_files(fs: &MemFs) -> usize {
    let names = fs.list_dir(Path::new(DIR)).unwrap();
    names.iter().filter(|n| n.ends_with(".sst")).count()
}

#[test]
fn compaction_moves_data_down_and_keeps_it_readable() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, tiny_levels());
    let mut model = std::collections::BTreeMap::new();
    for i in 0..6000u32 {
        // A scattered order, so that files at every level overlap new data.
        let key = format!("k{:04}", (i * 7919) % 1500).into_bytes();
        if i % 11 == 0 {
            db.delete(&key).unwrap();
            model.remove(&key);
        } else {
            db.put(&key, i.to_le_bytes()).unwrap();
            model.insert(key, i.to_le_bytes().to_vec());
        }
    }
    // Flush and compaction run in the background; let them catch up.
    db.wait_for_compactions().unwrap();
    let levels = db.level_file_counts();
    assert!(levels[0] < 2, "L0 within its trigger: {levels:?}");
    assert!(
        levels[2..].iter().sum::<usize>() > 0,
        "data reached deeper levels: {levels:?}"
    );
    assert_eq!(table_files(&fs), db.num_table_files(), "no obsolete tables");
    let check = |db: &Db| {
        assert_eq!(scan_all(db), model.clone().into_iter().collect::<Vec<_>>());
        for i in 0..1500u32 {
            let key = format!("k{i:04}").into_bytes();
            assert_eq!(db.get(&key).unwrap(), model.get(&key).cloned(), "k{i:04}");
        }
    };
    check(&db);
    drop(db);
    check(&open(&fs, tiny_levels()));
}

#[test]
fn compaction_keeps_files_that_an_open_scan_reads() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, tiny_levels());
    for i in 0..500u32 {
        db.put(format!("k{i:04}"), "old").unwrap();
    }
    db.flush().unwrap();
    let it = db.scan::<&str>(..).unwrap();
    for round in 0..4 {
        for i in 0..500u32 {
            db.put(format!("k{i:04}"), format!("new{round}")).unwrap();
        }
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert!(
        table_files(&fs) > db.num_table_files(),
        "the scan pins files"
    );
    let got: Vec<_> = it.map(Result::unwrap).collect();
    assert_eq!(got.len(), 500);
    assert!(got.iter().all(|(_, v)| v == b"old"));
    // The scan is gone, so the next cleanup removes what it pinned.
    db.put("x", "y").unwrap();
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert_eq!(table_files(&fs), db.num_table_files());
}

#[test]
fn compaction_works_on_the_real_file_system() {
    let dir = std::env::temp_dir().join(format!("ferrite-compaction-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for round in 0..2u32 {
        let db = Db::open(&dir, tiny_levels()).unwrap();
        for i in 0..1500u32 {
            db.put(
                format!("k{:04}", (i * 7919) % 500),
                (round, i).0.to_le_bytes(),
            )
            .unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
        assert_eq!(scan_all(&db).len(), 500);
        assert!(db.level_file_counts()[1..].iter().sum::<usize>() > 0);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

fn table_bytes(fs: &MemFs) -> u64 {
    let dir = Path::new(DIR);
    fs.list_dir(dir)
        .unwrap()
        .iter()
        .filter(|n| n.ends_with(".sst"))
        .map(|n| fs.file_size(&dir.join(n)).unwrap())
        .sum()
}

#[test]
fn overwrites_and_deletes_are_reclaimed() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, tiny_levels());
    for round in 0..20u32 {
        for i in 0..300u32 {
            db.put(format!("k{i:04}"), [round as u8; 40]).unwrap();
        }
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    // 20 rounds wrote about 360 KiB; the live data is about 18 KiB.
    assert!(table_bytes(&fs) < 100 * 1024, "{}", table_bytes(&fs));
}

/// Space is reclaimed when a tombstone reaches the data it hides. Here both
/// are in the two L0 files being merged and nothing lies deeper.
#[test]
fn merging_a_tombstone_with_its_data_removes_both() {
    let fs = Arc::new(MemFs::new());
    let db = open(
        &fs,
        Options {
            level0_file_compaction_trigger: 2,
            ..Options::default()
        },
    );
    for i in 0..300u32 {
        db.put(format!("k{i:04}"), [7u8; 40]).unwrap();
    }
    db.flush().unwrap();
    assert_eq!(db.num_table_files(), 1);
    for i in 0..300u32 {
        db.delete(format!("k{i:04}")).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert_eq!(db.num_table_files(), 0);
    assert_eq!(table_bytes(&fs), 0);
    assert_eq!(db.get("k0000").unwrap(), None);
    assert!(scan_all(&db).is_empty());
}

/// Reads of keys that always exist must never miss, however writes, flushes
/// and compactions interleave with them.
#[test]
fn reads_never_miss_while_compaction_discards_old_versions() {
    let fs = Arc::new(MemFs::new());
    let db = Arc::new(open(
        &fs,
        Options {
            write_buffer_size: 256,
            durability: Durability::Buffered,
            ..tiny_levels()
        },
    ));
    for k in 0..4u32 {
        db.put(format!("k{k}"), "v").unwrap();
    }
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    for k in 0..4u32 {
                        let got = db.get(format!("k{k}")).unwrap();
                        assert!(got.is_some(), "k{k} vanished");
                    }
                    assert_eq!(scan_all(&db).len(), 4);
                }
            });
        }
        for i in 0..20_000u32 {
            db.put(format!("k{}", i % 4), "v").unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
    });
}

/// `get` reads through an arc-swap guard, which holds no strong count while
/// its SuperVersion is current. The files it can see must survive the
/// compactions that replace them until the guard is dropped, because
/// obsolete-file deletion tracks readers with `Weak::upgrade`.
#[test]
fn a_guarded_read_keeps_its_files_through_compaction() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, tiny_levels());
    let table_numbers = |fs: &MemFs| -> std::collections::HashSet<u64> {
        let names = fs.list_dir(Path::new(DIR)).unwrap();
        names
            .iter()
            .filter_map(|n| match crate::filename::FileKind::parse(n) {
                Some(crate::filename::FileKind::Table(t)) => Some(t),
                _ => None,
            })
            .collect()
    };
    let write_round = |round: u32| {
        for i in 0..500u32 {
            db.put(format!("k{i:04}"), [round as u8; 20]).unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    };
    write_round(0);

    let (guard, _) = db.inner.super_version();
    let held: Vec<u64> = guard
        .version
        .files
        .iter()
        .flatten()
        .map(|f| f.number)
        .collect();
    assert!(!held.is_empty());
    for round in 1..6 {
        write_round(round);
    }
    let current: std::collections::HashSet<u64> = db
        .inner
        .super_version()
        .0
        .version
        .files
        .iter()
        .flatten()
        .map(|f| f.number)
        .collect();
    assert!(
        held.iter().any(|n| !current.contains(n)),
        "compaction should have replaced some of the guarded files"
    );
    let on_disk = table_numbers(&fs);
    for n in &held {
        assert!(on_disk.contains(n), "table {n} deleted under a guard");
    }

    drop(guard);
    write_round(6);
    let on_disk = table_numbers(&fs);
    assert!(
        held.iter().any(|n| !on_disk.contains(n)),
        "files are deleted once the guard is gone"
    );
}

#[test]
fn scans_open_files_as_they_reach_them_and_the_cache_is_bounded() {
    let fs = Arc::new(MemFs::new());
    {
        let db = open(&fs, tiny_levels());
        for i in 0..3000u32 {
            db.put(format!("k{i:05}"), [1u8; 20]).unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    }
    let opts = Options {
        max_open_tables: 3,
        ..tiny_levels()
    };
    let db = open(&fs, opts);
    // Nothing left to compact, so the cache holds only what reads opened.
    db.wait_for_compactions().unwrap();
    let files = db.num_table_files();
    let levels = db.level_file_counts();
    assert!(files > 10, "{levels:?}");

    let first = db.scan("k01500"..).unwrap().next().unwrap().unwrap();
    assert_eq!(first.0, b"k01500");
    let used_levels = levels[1..].iter().filter(|&&n| n > 0).count();
    assert!(
        db.inner.tables.cached().len() <= levels[0] + used_levels,
        "a short scan opens one file per level, not all {files}"
    );

    assert_eq!(scan_all(&db).len(), 3000);
    for i in (0..3000u32).step_by(101) {
        assert!(db.get(format!("k{i:05}")).unwrap().is_some(), "k{i:05}");
    }
    assert!(db.inner.tables.cached().len() <= 3);
}

#[test]
fn deleted_tables_leave_the_table_cache() {
    let fs = Arc::new(MemFs::new());
    let db = open(&fs, tiny_levels());
    for round in 0..10u32 {
        for i in 0..300u32 {
            db.put(format!("k{i:04}"), round.to_le_bytes()).unwrap();
        }
        assert_eq!(scan_all(&db).len(), 300);
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    let live: std::collections::HashSet<u64> = db
        .inner
        .super_version()
        .0
        .version
        .files
        .iter()
        .flatten()
        .map(|f| f.number)
        .collect();
    assert!(db.inner.tables.cached().iter().all(|n| live.contains(n)));
}

#[test]
fn repeated_reads_hit_the_block_cache_and_compaction_stays_out_of_it() {
    for block_cache_bytes in [0, 1 << 20] {
        let fs = Arc::new(MemFs::new());
        let db = open(
            &fs,
            Options {
                block_cache_bytes,
                ..tiny_levels()
            },
        );
        for i in 0..2000u32 {
            db.put(format!("k{:04}", (i * 7919) % 500), i.to_le_bytes())
                .unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
        assert!(db.level_file_counts()[1..].iter().sum::<usize>() > 0);
        assert_eq!(
            db.block_cache_hits_and_misses().0,
            0,
            "nothing read by the user yet"
        );
        let first = db.get("k0042").unwrap();
        let (_, misses) = db.block_cache_hits_and_misses();
        for _ in 0..10 {
            assert_eq!(db.get("k0042").unwrap(), first);
        }
        let (hits, misses_after) = db.block_cache_hits_and_misses();
        assert_eq!(misses_after, misses);
        assert_eq!(hits >= 10, block_cache_bytes > 0, "{hits}");
    }
}

fn file_bytes(fs: &MemFs, suffix: &str) -> u64 {
    let dir = Path::new(DIR);
    fs.list_dir(dir)
        .unwrap()
        .iter()
        .filter(|n| n.ends_with(suffix))
        .map(|n| fs.file_size(&dir.join(n)).unwrap())
        .sum()
}

#[test]
fn stats_match_the_bytes_on_disk() {
    let fs = Arc::new(MemFs::new());
    let db = open(
        &fs,
        Options {
            level0_file_compaction_trigger: 3,
            ..Options::default()
        },
    );
    assert_eq!(db.stats().write_amplification(), None);
    assert_eq!(db.stats().space_amplification(), None);

    let write_round = |round: u8| {
        for i in 0..200u32 {
            db.put(format!("k{i:04}"), [round; 30]).unwrap();
        }
    };
    write_round(0);
    let s = db.stats();
    assert_eq!(s.user_bytes_written, 200 * (5 + 30));
    assert_eq!(s.wal_bytes_written, file_bytes(&fs, ".log"));

    db.flush().unwrap();
    write_round(1);
    db.flush().unwrap();
    let before = db.stats();
    assert_eq!(before.levels[0].files, 2);
    assert_eq!(before.levels[0].bytes, file_bytes(&fs, ".sst"));
    assert_eq!(before.levels[0].bytes_written, file_bytes(&fs, ".sst"));

    // The third flush reaches the trigger and merges all of L0 into L1, in
    // the background.
    write_round(2);
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    let s = db.stats();
    assert_eq!(s.levels[0].files, 0);
    assert_eq!(s.levels[0].bytes_compacted, s.levels[0].bytes_written);
    assert_eq!(s.levels[1].bytes, file_bytes(&fs, ".sst"));
    assert_eq!(s.levels[1].bytes_written, s.levels[1].bytes);
    assert_eq!(s.space_amplification(), Some(1.0));
    let written = s.wal_bytes_written + s.levels[0].bytes_written + s.levels[1].bytes_written;
    assert_eq!(
        s.write_amplification(),
        Some(written as f64 / s.user_bytes_written as f64)
    );

    assert!(db.get("k0007").unwrap().is_some());
    assert!(db.get("k0007x").unwrap().is_none());
    let s = db.stats();
    assert_eq!(s.gets, 2);
    assert_eq!(s.levels[1].tables_searched, 1);
    assert_eq!(s.levels[1].filter_skips, 1);
    assert_eq!(s.read_amplification(), Some(0.5));
}

#[test]
fn compressed_and_uncompressed_tables_coexist() {
    use crate::CompressionType::{self, Lz4, None as Raw};
    use ferrite_core::fs::{FileSystem, MemFs};
    use std::path::Path;
    use std::sync::Arc;

    let fs = Arc::new(MemFs::new());
    let dir = Path::new("/db");
    let open = |compression: CompressionType| {
        // The default L0 trigger of 4 means only the last phase compacts.
        let opts = crate::Options {
            compression,
            ..crate::Options::default()
        };
        crate::Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, dir, opts).unwrap()
    };
    let key = |i: u32| format!("key{i:06}").into_bytes();
    let value = |i: u32, round: u8| vec![b'a' + round; 200 + (i % 7) as usize];
    let table_bytes = |db: &crate::Db| -> u64 { db.stats().levels.iter().map(|l| l.bytes).sum() };
    let check = |db: &crate::Db, rounds: u8| {
        for round in 0..rounds {
            for i in (0..1000).map(|i| i * 4 + u32::from(round)) {
                assert_eq!(db.get(key(i)).unwrap(), Some(value(i, round)), "key {i}");
            }
        }
        let n = db
            .scan::<&[u8]>(..)
            .unwrap()
            .inspect(|e| assert!(e.is_ok()))
            .count();
        assert_eq!(n, usize::from(rounds) * 1000);
    };
    let fill = |db: &crate::Db, round: u8| {
        // Interleaved, so the tables overlap and compaction must rewrite them.
        for i in (0..1000).map(|i| i * 4 + u32::from(round)) {
            db.put(key(i), value(i, round)).unwrap();
        }
        db.flush().unwrap();
    };

    let db = open(Raw);
    fill(&db, 0);
    let raw_bytes = table_bytes(&db);
    drop(db);

    let db = open(Lz4);
    check(&db, 1);
    fill(&db, 1);
    let lz4_bytes = table_bytes(&db) - raw_bytes;
    assert!(lz4_bytes < raw_bytes / 2, "{lz4_bytes} vs {raw_bytes}");
    check(&db, 2);
    drop(db);

    // Reading compressed tables does not depend on the option.
    let db = open(Raw);
    check(&db, 2);
    fill(&db, 2);
    drop(db);

    // The fourth L0 table triggers a compaction over both kinds.
    let db = open(Lz4);
    fill(&db, 3);
    db.wait_for_compactions().unwrap();
    assert_eq!(db.stats().levels[0].files, 0, "L0 was compacted");
    check(&db, 4);
    drop(db);

    check(&open(Raw), 4);
}
