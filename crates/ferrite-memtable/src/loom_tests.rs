//! Loom model checks of the single-writer skiplist. Built only with
//! `RUSTFLAGS="--cfg loom"`; see `docs/TESTING.md`.

use ferrite_core::key::{SeqNo, ValueKind, compare_internal_keys, encode_internal_key};
use loom::sync::Arc;
use loom::thread;

use crate::skiplist::SkipList;
use crate::sync::Ordering;

fn ikey(user: &[u8], seq: u64) -> Vec<u8> {
    let mut k = Vec::new();
    encode_internal_key(&mut k, user, SeqNo::new(seq).unwrap(), ValueKind::Put);
    k
}

/// Walks the whole list and checks order; returns the keys seen.
fn scan(list: &SkipList, universe: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut seen: Vec<Vec<u8>> = Vec::new();
    let mut c = list.cursor();
    c.seek_to_first();
    while c.valid() {
        let k = c.key().to_vec();
        assert!(universe.contains(&k), "saw a key that was never inserted");
        if let Some(prev) = seen.last() {
            assert!(compare_internal_keys(prev, &k).is_lt(), "keys out of order");
        }
        seen.push(k);
        c.next();
    }
    seen
}

fn lookup(list: &SkipList, key: &[u8], universe: &[Vec<u8>]) {
    let mut c = list.cursor();
    c.seek(key);
    if c.valid() {
        let k = c.key();
        assert!(universe.iter().any(|u| u.as_slice() == k));
        assert!(compare_internal_keys(k, key).is_ge());
    }
}

fn run(publish: Ordering) {
    // A tall node inserted after a short one, so towers share a level-0 link.
    let keys: Vec<(Vec<u8>, usize)> = vec![(ikey(b"b", 1), 1), (ikey(b"a", 2), 2)];
    let universe: Vec<Vec<u8>> = keys.iter().map(|(k, _)| k.clone()).collect();
    let list = Arc::new(SkipList::new());

    let writer = {
        let list = list.clone();
        thread::spawn(move || {
            for (k, h) in &keys {
                list.insert_for_loom(k, b"v", *h, publish);
            }
        })
    };
    // Reader 1 does a point lookup, reader 2 a full ordered iteration.
    let getter = {
        let list = list.clone();
        let universe = universe.clone();
        thread::spawn(move || lookup(&list, &universe[0], &universe))
    };
    let scanner = {
        let list = list.clone();
        let universe = universe.clone();
        thread::spawn(move || {
            scan(&list, &universe);
        })
    };
    let readers = vec![getter, scanner];

    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
    assert_eq!(scan(&list, &universe).len(), 2);
}

#[test]
fn one_writer_two_readers() {
    loom::model(|| run(Ordering::Release));
}

/// Negative control: publishing with `Relaxed` must be caught by the
/// initialization marker as a causality violation.
#[test]
#[should_panic]
fn relaxed_publish_is_detected() {
    loom::model(|| run(Ordering::Relaxed));
}
