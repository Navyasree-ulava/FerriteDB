//! Random operation sequences run against FerriteDB and a `BTreeMap`.

mod common;

use std::ops::Bound;
use std::sync::Arc;

use common::{Model, contents, open, small_options};
use ferritedb::{Durability, MemFs, WriteBatch};
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Write {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

#[derive(Debug, Clone)]
enum Op {
    Write(Vec<Write>, bool),
    Get(Vec<u8>),
    Scan(Bound<Vec<u8>>, Bound<Vec<u8>>),
    Flush,
    Reopen,
}

/// A tiny alphabet, so that overwrites and deletes of live keys are common.
/// Includes the empty key and the extreme byte values.
fn key() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(prop::sample::select(vec![0u8, b'a', b'b', 0xff]), 0..4)
}

fn write() -> impl Strategy<Value = Write> {
    prop_oneof![
        3 => (key(), prop::collection::vec(any::<u8>(), 0..100))
            .prop_map(|(k, v)| Write::Put(k, v)),
        1 => key().prop_map(Write::Delete),
    ]
}

fn bound() -> impl Strategy<Value = Bound<Vec<u8>>> {
    prop_oneof![
        Just(Bound::Unbounded),
        key().prop_map(Bound::Included),
        key().prop_map(Bound::Excluded),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        10 => (prop::collection::vec(write(), 1..6), any::<bool>())
            .prop_map(|(w, sync)| Op::Write(w, sync)),
        4 => key().prop_map(Op::Get),
        2 => (bound(), bound()).prop_map(|(a, b)| Op::Scan(a, b)),
        1 => Just(Op::Flush),
        1 => Just(Op::Reopen),
    ]
}

fn in_range(k: &[u8], start: &Bound<Vec<u8>>, end: &Bound<Vec<u8>>) -> bool {
    let after_start = match start {
        Bound::Unbounded => true,
        Bound::Included(s) => k >= s.as_slice(),
        Bound::Excluded(s) => k > s.as_slice(),
    };
    let before_end = match end {
        Bound::Unbounded => true,
        Bound::Included(e) => k <= e.as_slice(),
        Bound::Excluded(e) => k < e.as_slice(),
    };
    after_start && before_end
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn behaves_like_a_btreemap(
        ops in prop::collection::vec(op(), 1..120),
        write_buffer in 256usize..8192,
    ) {
        let fs = Arc::new(MemFs::new());
        let mut db = Some(open(&fs, small_options(write_buffer)).unwrap());
        let mut model = Model::new();

        for op in ops {
            let d = db.as_ref().unwrap();
            match op {
                Op::Write(writes, sync) => {
                    let mut batch = WriteBatch::new();
                    for w in writes {
                        match w {
                            Write::Put(k, v) => {
                                batch.put(&k, &v);
                                model.insert(k, v);
                            }
                            Write::Delete(k) => {
                                batch.delete(&k);
                                model.remove(&k);
                            }
                        }
                    }
                    let durability = if sync { Durability::Sync } else { Durability::Buffered };
                    d.write_with(&batch, durability).unwrap();
                }
                Op::Get(k) => prop_assert_eq!(d.get(&k).unwrap(), model.get(&k).cloned()),
                Op::Scan(start, end) => {
                    let got: Vec<_> = d
                        .scan::<Vec<u8>>((start.clone(), end.clone()))
                        .unwrap()
                        .collect::<Result<_, _>>()
                        .unwrap();
                    let want: Vec<_> = model
                        .iter()
                        .filter(|(k, _)| in_range(k, &start, &end))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    prop_assert_eq!(got, want);
                }
                Op::Flush => d.flush().unwrap(),
                Op::Reopen => {
                    drop(db.take()); // release the lock first
                    db = Some(open(&fs, small_options(write_buffer)).unwrap());
                }
            }
        }
        drop(db.take());
        let db = open(&fs, small_options(write_buffer)).unwrap();
        prop_assert_eq!(contents(&db).unwrap(), model);
    }
}
