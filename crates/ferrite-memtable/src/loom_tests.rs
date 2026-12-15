//! Loom model checks of the skiplist: one writer with readers, and two
//! writers racing for the same splice. Built only with
//! `RUSTFLAGS="--cfg loom"`; see `docs/TESTING.md`.

use ferrite_core::key::{SeqNo, ValueKind, compare_internal_keys, encode_internal_key};
use loom::sync::Arc;
use loom::thread;

use crate::MAX_HEIGHT;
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
#[should_panic(expected = "Causality violation")]
fn relaxed_publish_is_detected() {
    loom::model(|| run(Ordering::Relaxed));
}

/// Checks the finished list's structure: every level is sorted, level 0
/// holds exactly `universe`, and each level is a subset of the one below.
fn check_structure(list: &SkipList, universe: &[Vec<u8>]) {
    let mut below: Option<Vec<Vec<u8>>> = None;
    for level in 0..MAX_HEIGHT {
        let keys = list.keys_at_level(level);
        for w in keys.windows(2) {
            assert!(
                compare_internal_keys(&w[0], &w[1]).is_lt(),
                "level {level} out of order"
            );
        }
        match &below {
            None => {
                let mut want = universe.to_vec();
                want.sort_by(|a, b| compare_internal_keys(a, b));
                assert_eq!(keys, want, "an insert was lost at level 0");
            }
            Some(lower) => assert!(
                keys.iter().all(|k| lower.contains(k)),
                "level {level} has a node missing from the level below"
            ),
        }
        below = Some(keys);
    }
    assert_eq!(list.len(), universe.len());
}

/// Two writers insert adjacent keys after an existing tall node, so both
/// find the same splice (that node at every level) and race on the same
/// links, while a reader scans. Heights are forced to control which levels
/// collide.
fn two_writers(heights: (usize, usize), publish: Ordering) {
    let universe = vec![ikey(b"a", 1), ikey(b"b", 2), ikey(b"c", 3)];
    let list = Arc::new(SkipList::new());
    list.insert_for_loom(&universe[0], b"v", 3, Ordering::Release);

    let spawn_writer = |key: Vec<u8>, height: usize| {
        let list = list.clone();
        thread::spawn(move || list.insert_for_loom(&key, b"v", height, publish))
    };
    let w1 = spawn_writer(universe[1].clone(), heights.0);
    let w2 = spawn_writer(universe[2].clone(), heights.1);
    // The scan asserts sorted order and that only inserted keys appear.
    scan(&list, &universe);

    w1.join().unwrap();
    w2.join().unwrap();
    check_structure(&list, &universe);
}

#[test]
fn two_writers_heights_1_3() {
    loom::model(|| two_writers((1, 3), Ordering::Release));
}

#[test]
fn two_writers_heights_3_1() {
    loom::model(|| two_writers((3, 1), Ordering::Release));
}

#[test]
fn two_writers_heights_2_2() {
    loom::model(|| two_writers((2, 2), Ordering::Release));
}

/// Negative control: linking with a `Relaxed` CAS must be caught, since the
/// other writer or the reader then reads a node it has no happens-before
/// edge to.
#[test]
#[should_panic(expected = "Causality violation")]
fn two_writers_relaxed_link_is_detected() {
    loom::model(|| two_writers((2, 2), Ordering::Relaxed));
}
