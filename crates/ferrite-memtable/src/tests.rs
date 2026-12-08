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
