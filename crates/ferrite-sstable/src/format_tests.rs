//! Block and table round-trip and corruption tests.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use ferrite_core::fs::{FileSystem, MemFs};
use ferrite_core::iter::{InternalIterator, collect_remaining};
use ferrite_core::{InternalKey, SeqNo, ValueKind};
use proptest::prelude::*;

use crate::{
    Block, BlockBuilder, BlockIter, FOOTER_SIZE, Footer, Table, TableBuilder, TableOptions,
};

fn ik(user_key: &[u8], seq: u64) -> Vec<u8> {
    InternalKey::new(user_key, SeqNo::new(seq).unwrap(), ValueKind::Put)
        .as_bytes()
        .to_vec()
}

/// `n` sorted entries with shared prefixes (good for prefix compression).
fn entries(n: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..n)
        .map(|i| {
            (
                ik(format!("key{i:08}").as_bytes(), 1),
                format!("value-{i}").repeat(i % 5).into_bytes(),
            )
        })
        .collect()
}

fn build_table(fs: &MemFs, entries: &[(Vec<u8>, Vec<u8>)], block_size: usize) -> Arc<Table> {
    let path = Path::new("/db/000007.sst");
    fs.create_dir_all(Path::new("/db")).unwrap();
    let opts = TableOptions {
        block_size,
        ..TableOptions::default()
    };
    let mut b = TableBuilder::new(fs.create(path).unwrap(), opts);
    for (k, v) in entries {
        b.add(k, v).unwrap();
    }
    let props = b.finish().unwrap();
    assert_eq!(props.num_entries, entries.len() as u64);
    assert_eq!(props.file_size, fs.file_size(path).unwrap());
    if let (Some(first), Some(last)) = (entries.first(), entries.last()) {
        assert_eq!(props.smallest, first.0);
        assert_eq!(props.largest, last.0);
    }
    Table::open(fs.open_random_access(path).unwrap(), 7).unwrap()
}

#[test]
fn footer_roundtrip_and_validation() {
    let f = Footer {
        metaindex: crate::BlockHandle {
            offset: 100,
            size: 8,
        },
        index: crate::BlockHandle {
            offset: 113,
            size: 4000,
        },
    };
    let enc = f.encode();
    assert_eq!(enc.len(), FOOTER_SIZE);
    assert_eq!(Footer::decode(&enc).unwrap(), f);
    for i in 0..FOOTER_SIZE {
        let mut bad = enc;
        bad[i] ^= 1;
        assert!(
            Footer::decode(&bad).unwrap_err().is_corruption(),
            "byte {i}"
        );
    }
}

#[test]
fn block_iterates_and_seeks() {
    let data = entries(100);
    let mut b = BlockBuilder::new(16);
    for (k, v) in &data {
        b.add(k, v);
    }
    let block = Arc::new(Block::new(b.finish()).unwrap());
    let mut it = BlockIter::new(Arc::clone(&block));
    it.seek_to_first();
    assert_eq!(collect_remaining(&mut it).unwrap(), data);

    for (i, (k, v)) in data.iter().enumerate() {
        it.seek(k);
        assert!(it.valid(), "seek to existing key {i}");
        assert_eq!((it.key(), it.value()), (k.as_slice(), v.as_slice()));
    }
    // Between keys: seeking "key00000005x" lands on key00000006.
    it.seek(&ik(b"key00000005x", 1));
    assert_eq!(it.key(), data[6].0);
    it.seek(&ik(b"zzz", 1));
    assert!(!it.valid());
    it.seek(&ik(b"", 1));
    assert_eq!(it.key(), data[0].0);
}

#[test]
fn malformed_blocks_are_rejected() {
    assert!(Block::new(vec![]).is_err());
    assert!(Block::new(vec![0, 0, 0, 0]).is_err(), "zero restarts");
    assert!(
        Block::new(vec![0xff, 0, 0, 0, 1, 0, 0, 0]).is_err(),
        "restart past entries"
    );
}

#[test]
fn table_roundtrip_with_many_blocks() {
    let fs = MemFs::new();
    let data = entries(5_000);
    let table = build_table(&fs, &data, 256);

    let mut it = table.iter();
    it.seek_to_first();
    assert_eq!(collect_remaining(&mut it).unwrap(), data);

    for (k, v) in data.iter().step_by(37) {
        assert_eq!(table.seek_entry(k).unwrap(), Some((k.clone(), v.clone())));
        it.seek(k);
        assert_eq!(it.key(), k.as_slice());
    }
    assert_eq!(table.seek_entry(&ik(b"zzz", 1)).unwrap(), None);
}

#[test]
fn empty_table() {
    let fs = MemFs::new();
    let table = build_table(&fs, &[], 4096);
    let mut it = table.iter();
    it.seek_to_first();
    assert!(!it.valid());
    assert!(it.status().is_ok());
    assert_eq!(table.seek_entry(&ik(b"a", 1)).unwrap(), None);
}

#[test]
fn any_flipped_byte_is_detected_or_harmless() {
    let fs = MemFs::new();
    let data = entries(300);
    build_table(&fs, &data, 512);
    let path = Path::new("/db/000007.sst");
    let f = fs.open_random_access(path).unwrap();
    let mut original = vec![0u8; f.size() as usize];
    f.read_exact_at(&mut original, 0).unwrap();

    // Flip one bit at a spread of offsets covering data, index and footer.
    let step = (original.len() / 97).max(1);
    for offset in (0..original.len())
        .step_by(step)
        .chain(original.len() - FOOTER_SIZE..original.len())
    {
        let mut bytes = original.clone();
        bytes[offset] ^= 0x10;
        let mut w = fs.create(path).unwrap();
        w.append(&bytes).unwrap();
        w.sync().unwrap();

        let table = match Table::open(fs.open_random_access(path).unwrap(), 7) {
            Ok(t) => t,
            Err(e) => {
                assert!(e.is_corruption(), "offset {offset}: {e}");
                continue;
            }
        };
        // Every lookup returns the right answer or a corruption error;
        // never a wrong value.
        for (k, v) in &data {
            match table.seek_entry(k) {
                Ok(got) => assert_eq!(got, Some((k.clone(), v.clone())), "offset {offset}"),
                Err(e) => assert!(e.is_corruption(), "offset {offset}: {e}"),
            }
        }
        let mut it = table.iter();
        it.seek_to_first();
        match collect_remaining(&mut it) {
            Ok(all) => assert_eq!(all, data, "offset {offset}"),
            Err(e) => assert!(e.is_corruption(), "offset {offset}: {e}"),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn table_seek_matches_btreemap(
        keys in proptest::collection::btree_set(proptest::collection::vec(0u8..8, 0..6), 0..300),
        probes in proptest::collection::vec(proptest::collection::vec(0u8..8, 0..6), 0..30),
        block_size in 64usize..2048,
    ) {
        // Keyed by user key: with equal sequence numbers, internal-key order
        // is user-key order. (Raw internal-key bytes would NOT sort correctly.)
        let model: BTreeMap<Vec<u8>, Vec<u8>> =
            keys.iter().map(|k| (k.clone(), k.iter().rev().copied().collect())).collect();
        let data: Vec<_> = model.iter().map(|(k, v)| (ik(k, 1), v.clone())).collect();
        let fs = MemFs::new();
        let table = build_table(&fs, &data, block_size);
        let mut it = table.iter();
        for p in probes {
            let target = ik(&p, 1);
            let want = model.range(p.clone()..).next().map(|(k, v)| (ik(k, 1), v.clone()));
            prop_assert_eq!(table.seek_entry(&target).unwrap(), want.clone());
            it.seek(&target);
            prop_assert_eq!(it.valid().then(|| (it.key().to_vec(), it.value().to_vec())), want);
        }
    }
}

#[test]
fn filter_covers_every_user_key_and_is_optional() {
    for bits in [0, 10] {
        let fs = MemFs::new();
        fs.create_dir_all(Path::new("/t")).unwrap();
        let path = Path::new("/t/f.sst");
        let opts = TableOptions {
            bloom_bits_per_key: bits,
            ..TableOptions::default()
        };
        let mut b = TableBuilder::new(fs.create(path).unwrap(), opts);
        for i in 0..500u32 {
            b.add(&ik(format!("k{i:04}").as_bytes(), 1), b"v").unwrap();
        }
        b.finish().unwrap();
        let table = Table::open(fs.open_random_access(path).unwrap(), 1).unwrap();
        assert!((0..500u32).all(|i| table.may_contain(format!("k{i:04}").as_bytes())));
        let absent = (0..500u32)
            .filter(|i| !table.may_contain(format!("x{i:04}").as_bytes()))
            .count();
        if bits == 0 {
            assert_eq!(absent, 0, "without a filter nothing is ruled out");
        } else {
            assert!(absent > 450, "only {absent} ruled out");
        }
    }
}
