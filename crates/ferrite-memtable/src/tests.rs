//! Memtable and skiplist tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ferrite_core::iter::{InternalIterator, collect_remaining};
use ferrite_core::key::{InternalKey, ParsedInternalKey};
use ferrite_core::{SeqNo, ValueKind};
use proptest::prelude::*;

use crate::{Lookup, MemTable, SkipList};

fn seq(v: u64) -> SeqNo {
    SeqNo::new(v).unwrap()
}

/// Fewer iterations under Miri, which is ~1000x slower.
const fn scaled(n: usize) -> usize {
    if cfg!(miri) { n / 100 + 2 } else { n }
}

#[test]
fn empty_memtable() {
    let m = Arc::new(MemTable::new());
    assert!(m.is_empty());
    assert_eq!(m.get(b"k", SeqNo::MAX), Lookup::NotFound);
    let mut it = m.iter();
    it.seek_to_first();
    assert!(!it.valid());
}

#[test]
fn get_respects_snapshots_and_tombstones() {
    let m = MemTable::new();
    m.add(seq(1), ValueKind::Put, b"k", b"v1");
    m.add(seq(5), ValueKind::Put, b"k", b"v5");
    m.add(seq(9), ValueKind::Delete, b"k", b"");
    m.add(seq(3), ValueKind::Put, b"other", b"o");

    assert_eq!(m.get(b"k", seq(0)), Lookup::NotFound);
    assert_eq!(m.get(b"k", seq(1)), Lookup::Found(b"v1".to_vec()));
    assert_eq!(m.get(b"k", seq(4)), Lookup::Found(b"v1".to_vec()));
    assert_eq!(m.get(b"k", seq(5)), Lookup::Found(b"v5".to_vec()));
    assert_eq!(m.get(b"k", seq(9)), Lookup::Deleted);
    assert_eq!(m.get(b"k", SeqNo::MAX), Lookup::Deleted);
    assert_eq!(
        m.get(b"j", SeqNo::MAX),
        Lookup::NotFound,
        "no prefix confusion"
    );
    assert_eq!(m.get(b"kk", SeqNo::MAX), Lookup::NotFound);
    assert_eq!(m.len(), 4);
}

#[test]
fn large_values_and_memory_accounting() {
    let m = MemTable::new();
    let before = m.approximate_memory_usage();
    let big = vec![7u8; 600 * 1024]; // dedicated arena chunk
    m.add(seq(1), ValueKind::Put, b"big", &big);
    m.add(seq(2), ValueKind::Put, b"small", b"x");
    assert!(m.approximate_memory_usage() >= before + big.len());
    assert_eq!(m.get(b"big", SeqNo::MAX), Lookup::Found(big));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(if cfg!(miri) { 2 } else { 128 }))]

    /// The memtable iterator must enumerate exactly what a BTreeMap ordered
    /// by internal key holds, and seeks must land where the model says.
    #[test]
    fn matches_btreemap_model(
        ops in proptest::collection::vec(
            (proptest::collection::vec(0u8..4, 0..4), any::<bool>(), proptest::collection::vec(any::<u8>(), 0..16)),
            0..200,
        ),
        probes in proptest::collection::vec(proptest::collection::vec(0u8..4, 0..4), 0..20),
    ) {
        let m = Arc::new(MemTable::new());
        let mut model: BTreeMap<InternalKey, Vec<u8>> = BTreeMap::new();
        for (i, (key, is_put, value)) in ops.iter().enumerate() {
            let s = seq(i as u64 + 1);
            let kind = if *is_put { ValueKind::Put } else { ValueKind::Delete };
            let value = if *is_put { value.clone() } else { Vec::new() };
            m.add(s, kind, key, &value);
            model.insert(InternalKey::new(key, s, kind), value);
        }

        let mut it = m.iter();
        it.seek_to_first();
        let got = collect_remaining(&mut it).unwrap();
        let want: Vec<_> = model.iter().map(|(k, v)| (k.as_bytes().to_vec(), v.clone())).collect();
        prop_assert_eq!(got, want);

        for probe in probes {
            let target = InternalKey::for_lookup(&probe, SeqNo::MAX);
            it.seek(target.as_bytes());
            let expected = model.range(target.clone()..).next().map(|(k, _)| k.as_bytes().to_vec());
            prop_assert_eq!(it.valid().then(|| it.key().to_vec()), expected);

            // Point lookups agree with the newest model version.
            let newest = model
                .range(target..)
                .next()
                .filter(|(k, _)| k.user_key() == probe.as_slice());
            let expected_lookup = match newest {
                None => Lookup::NotFound,
                Some((k, v)) => match k.parsed().kind {
                    ValueKind::Put => Lookup::Found(v.clone()),
                    ValueKind::Delete => Lookup::Deleted,
                    ValueKind::BlobIndex => unreachable!("memtables hold no blob pointers"),
                },
            };
            prop_assert_eq!(m.get(&probe, SeqNo::MAX), expected_lookup);
        }
    }
}

/// One writer inserts while readers scan. Every scan must be sorted and only
/// contain complete entries (value derived from key).
#[test]
fn concurrent_readers_see_sorted_complete_entries() {
    let n = scaled(20_000);
    let list = Arc::new(SkipList::new());
    let done = Arc::new(AtomicBool::new(false));

    let readers: Vec<_> = (0..4)
        .map(|_| {
            let list = Arc::clone(&list);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                let mut scans = 0u64;
                loop {
                    let finished = done.load(Ordering::Acquire);
                    let mut c = list.cursor();
                    c.seek_to_first();
                    let mut prev: Option<Vec<u8>> = None;
                    let mut count = 0usize;
                    while c.valid() {
                        let key = c.key();
                        let parsed = ParsedInternalKey::parse(key).expect("well-formed key");
                        assert_eq!(c.value(), parsed.user_key, "torn or mismatched entry");
                        if let Some(p) = &prev {
                            assert!(
                                ferrite_core::key::compare_internal_keys(p, key).is_lt(),
                                "out of order"
                            );
                        }
                        prev = Some(key.to_vec());
                        count += 1;
                        c.next();
                    }
                    scans += 1;
                    if finished {
                        assert_eq!(count, n, "final scan must see every entry");
                        return scans;
                    }
                }
            })
        })
        .collect();

    for i in 0..n {
        // Pseudo-random insertion order exercises every tower height.
        let id = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) % (n as u64 * 4);
        let user_key = format!("{id:012}-{i}");
        let ik = InternalKey::new(user_key.as_bytes(), seq(i as u64 + 1), ValueKind::Put);
        let (prefix, suffix) = ik.as_bytes().split_at(user_key.len());
        list.insert(prefix, suffix, user_key.as_bytes());
    }
    done.store(true, Ordering::Release);
    for r in readers {
        assert!(r.join().unwrap() >= 1);
    }
    assert_eq!(list.len(), n);
}

type Ops = Vec<(Vec<u8>, Vec<u8>)>;

/// Inserts `ops[i]` (user key, value) with sequence number `i + 1`, split
/// round-robin across `threads` writer threads that run at once.
fn insert_concurrently(list: &Arc<SkipList>, ops: &Arc<Ops>, threads: usize) {
    let writers: Vec<_> = (0..threads)
        .map(|t| {
            let list = Arc::clone(list);
            let ops = Arc::clone(ops);
            std::thread::spawn(move || {
                for (i, (user_key, value)) in ops.iter().enumerate().skip(t).step_by(threads) {
                    let ik = InternalKey::new(user_key, seq(i as u64 + 1), ValueKind::Put);
                    let (prefix, suffix) = ik.as_bytes().split_at(user_key.len());
                    list.insert(prefix, suffix, value);
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
}

/// Checks `list` against a BTreeMap model of `ops` (as inserted by
/// `insert_concurrently`): same entries in the same order, correct `len`,
/// and every skiplist level sorted and a subset of the level below.
fn check_against_model(list: &SkipList, ops: &Ops) {
    let model: BTreeMap<InternalKey, Vec<u8>> = ops
        .iter()
        .enumerate()
        .map(|(i, (k, v))| {
            (
                InternalKey::new(k, seq(i as u64 + 1), ValueKind::Put),
                v.clone(),
            )
        })
        .collect();
    let want: Vec<_> = model
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
        .collect();
    let mut got = Vec::new();
    let mut c = list.cursor();
    c.seek_to_first();
    while c.valid() {
        got.push((c.key().to_vec(), c.value().to_vec()));
        c.next();
    }
    assert_eq!(got, want);
    assert_eq!(list.len(), ops.len());

    let mut below = got.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
    for level in 1..crate::MAX_HEIGHT {
        let keys = list.keys_at_level(level);
        for w in keys.windows(2) {
            assert!(
                ferrite_core::key::compare_internal_keys(&w[0], &w[1]).is_lt(),
                "level {level} out of order"
            );
        }
        assert!(
            keys.iter().all(|k| below
                .binary_search_by(|b| ferrite_core::key::compare_internal_keys(b, k))
                .is_ok()),
            "level {level} has a node missing from the level below"
        );
        below = keys;
    }
}

/// Several writers insert at once into a small key space, so they keep
/// colliding on the same splices, while a reader scans.
#[test]
fn concurrent_writers_lose_nothing() {
    let threads = 4;
    let n = scaled(20_000);
    let ops: Arc<Ops> = Arc::new(
        (0..n)
            .map(|i| {
                let id = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) % 64;
                (
                    format!("{id:02}").into_bytes(),
                    (i as u64).to_le_bytes().to_vec(),
                )
            })
            .collect(),
    );

    let list = Arc::new(SkipList::new());
    let done = Arc::new(AtomicBool::new(false));
    let reader = {
        let list = Arc::clone(&list);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            while !done.load(Ordering::Acquire) {
                let mut c = list.cursor();
                c.seek_to_first();
                let mut prev: Option<Vec<u8>> = None;
                while c.valid() {
                    let key = c.key();
                    let parsed = ParsedInternalKey::parse(key).expect("well-formed key");
                    // The value is the op index, i.e. seqno - 1.
                    let index = (parsed.seqno.get() - 1).to_le_bytes();
                    assert_eq!(c.value(), index, "torn or mismatched entry");
                    if let Some(p) = &prev {
                        assert!(
                            ferrite_core::key::compare_internal_keys(p, key).is_lt(),
                            "out of order"
                        );
                    }
                    prev = Some(key.to_vec());
                    c.next();
                }
            }
        })
    };

    insert_concurrently(&list, &ops, threads);
    done.store(true, Ordering::Release);
    reader.join().unwrap();
    check_against_model(&list, &ops);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(if cfg!(miri) { 2 } else { 64 }))]

    /// Concurrent inserts with disjoint sequence numbers give the same list
    /// as a BTreeMap model, whatever the interleaving.
    #[test]
    fn concurrent_inserts_match_btreemap_model(
        ops in proptest::collection::vec(
            (proptest::collection::vec(0u8..4, 0..4), proptest::collection::vec(any::<u8>(), 0..16)),
            0..if cfg!(miri) { 40 } else { 400 },
        ),
        threads in 2usize..6,
    ) {
        let list = Arc::new(SkipList::new());
        let ops = Arc::new(ops);
        insert_concurrently(&list, &ops, threads);
        check_against_model(&list, &ops);
    }
}

#[test]
fn latest_finds_the_newest_version_of_exactly_that_key() {
    use ferrite_core::{SeqNo, ValueKind};

    let seq = |n| SeqNo::new(n).unwrap();
    let mem = crate::MemTable::new();
    assert_eq!(mem.latest(b"a"), None);
    mem.add(seq(9), ValueKind::Put, b"ab", b"longer");
    assert_eq!(mem.latest(b"a"), None, "a prefix of a stored key");
    assert_eq!(mem.latest(b"abc"), None, "a stored key is a prefix of it");
    mem.add(seq(3), ValueKind::Put, b"a", b"old");
    mem.add(seq(5), ValueKind::Put, b"a", b"new");
    assert_eq!(mem.latest(b"a"), Some((seq(5), ValueKind::Put)));
    mem.add(seq(7), ValueKind::Delete, b"a", b"");
    assert_eq!(mem.latest(b"a"), Some((seq(7), ValueKind::Delete)));
    assert_eq!(mem.latest(b"ab"), Some((seq(9), ValueKind::Put)));
    mem.add(SeqNo::MAX, ValueKind::Put, b"a", b"max");
    assert_eq!(mem.latest(b"a"), Some((SeqNo::MAX, ValueKind::Put)));
}
