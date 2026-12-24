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
fn key_anchors_cover_the_table_in_similar_runs() {
    let fs = MemFs::new();
    let entries = entries(1000);
    let table = build_table(&fs, &entries, 128);
    let all = table.key_anchors(usize::MAX).unwrap();
    assert!(all.len() > 100, "one per block: {}", all.len());
    let bytes = |a: &[(Vec<u8>, u64)]| a.iter().map(|a| a.1).sum::<u64>();
    for max in [0, 1, 7, 50] {
        let some = table.key_anchors(max).unwrap();
        assert!(!some.is_empty() && some.len() <= max + 1, "{max}");
        assert!(some.windows(2).all(|w| w[0].0 < w[1].0));
        assert_eq!(some.last().unwrap().0, entries.last().unwrap().0);
        assert_eq!(bytes(&some), bytes(&all));
    }
    assert!(
        build_table(&fs, &[], 128)
            .key_anchors(4)
            .unwrap()
            .is_empty()
    );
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

mod lz4 {
    use ferrite_core::checksum;

    use super::*;
    use crate::compression::{MAX_DECOMPRESSED_SIZE, compress, decompress};
    use crate::{BLOCK_TRAILER_SIZE, BlockCache, BlockHandle, CompressionType};

    const PATH: &str = "/db/000007.sst";

    fn noise(len: usize, mut state: u64) -> Vec<u8> {
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 24) as u8
            })
            .collect()
    }

    fn write_table(fs: &MemFs, data: &[(Vec<u8>, Vec<u8>)], compression: CompressionType) {
        fs.create_dir_all(Path::new("/db")).unwrap();
        let opts = TableOptions {
            compression,
            ..TableOptions::default()
        };
        let mut b = TableBuilder::new(fs.create(Path::new(PATH)).unwrap(), opts);
        for (k, v) in data {
            b.add(k, v).unwrap();
        }
        b.finish().unwrap();
    }

    fn file_bytes(fs: &MemFs) -> Vec<u8> {
        let f = fs.open_random_access(Path::new(PATH)).unwrap();
        let mut bytes = vec![0u8; f.size() as usize];
        f.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    }

    fn open() -> impl Fn(&MemFs) -> Arc<Table> {
        |fs| Table::open(fs.open_random_access(Path::new(PATH)).unwrap(), 7).unwrap()
    }

    fn data_handles(table: &Table) -> Vec<BlockHandle> {
        let mut it = BlockIter::new(Arc::clone(table.index_for_test()));
        it.seek_to_first();
        let mut out = Vec::new();
        while it.valid() {
            out.push(BlockHandle::decode_from(it.value()).unwrap().0);
            it.next();
        }
        out
    }

    fn types(fs: &MemFs) -> Vec<u8> {
        let bytes = file_bytes(fs);
        data_handles(&open()(fs))
            .iter()
            .map(|h| bytes[(h.offset + h.size) as usize])
            .collect()
    }

    fn check_contents(fs: &MemFs, data: &[(Vec<u8>, Vec<u8>)]) {
        let table = open()(fs);
        let mut it = table.iter();
        it.seek_to_first();
        assert_eq!(collect_remaining(&mut it).unwrap(), data);
        for (k, v) in data.iter().step_by(17) {
            assert_eq!(table.seek_entry(k).unwrap(), Some((k.clone(), v.clone())));
        }
    }

    fn with_values(n: usize, value: impl Fn(usize) -> Vec<u8>) -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..n)
            .map(|i| (ik(format!("key{i:08}").as_bytes(), 1), value(i)))
            .collect()
    }

    #[test]
    fn compressible_data_roundtrips_and_shrinks() {
        let data = with_values(2_000, |_| vec![b'a'; 100]);
        let fs = MemFs::new();
        write_table(&fs, &data, CompressionType::None);
        let raw_size = file_bytes(&fs).len();
        write_table(&fs, &data, CompressionType::Lz4);
        assert!(file_bytes(&fs).len() < raw_size / 2);
        let types = types(&fs);
        assert!(types.len() > 10);
        assert!(types[..types.len() - 1].iter().all(|&t| t == 1));
        check_contents(&fs, &data);
    }

    #[test]
    fn incompressible_data_is_stored_raw() {
        let data = with_values(400, |i| noise(512, i as u64 + 1));
        let fs = MemFs::new();
        write_table(&fs, &data, CompressionType::None);
        let raw = file_bytes(&fs);
        write_table(&fs, &data, CompressionType::Lz4);
        assert_eq!(file_bytes(&fs), raw);
        check_contents(&fs, &data);
    }

    #[test]
    fn one_table_can_mix_raw_and_compressed_blocks() {
        let data = with_values(800, |i| {
            if i < 400 {
                vec![b'a'; 512]
            } else {
                noise(512, i as u64)
            }
        });
        let fs = MemFs::new();
        write_table(&fs, &data, CompressionType::Lz4);
        let types = types(&fs);
        assert!(types.contains(&0) && types.contains(&1));
        check_contents(&fs, &data);
    }

    #[test]
    fn savings_threshold() {
        // Noise with a run of zeros: the savings grow with the run.
        let mut seen = [false; 2];
        for zeros in 0..1024 {
            let mut raw = noise(4096, 9);
            raw[..zeros].fill(0);
            let mut full = vec![0u8; lz4_flex::block::get_maximum_output_size(raw.len())];
            let stored = 4 + lz4_flex::block::compress_into(&raw, &mut full).unwrap();
            let kept = compress(&raw);
            assert_eq!(kept.is_some(), stored * 8 <= raw.len() * 7, "{zeros}");
            if let Some(kept) = &kept {
                assert_eq!(decompress(kept).unwrap(), raw);
            }
            seen[usize::from(kept.is_some())] = true;
        }
        assert_eq!(seen, [true; 2]);
        assert_eq!(compress(&[]), None);
    }

    #[test]
    fn cache_is_charged_the_decompressed_size() {
        let data = with_values(30, |_| vec![b'a'; 100]);
        let fs = MemFs::new();
        write_table(&fs, &data, CompressionType::Lz4);
        let cache = Arc::new(BlockCache::with_shards(
            1 << 20,
            ferrite_cache::Policy::Lru,
            1,
        ));
        let file = fs.open_random_access(Path::new(PATH)).unwrap();
        let table = Table::open_cached(file, 7, Some(Arc::clone(&cache))).unwrap();
        let handle = data_handles(&table)[0];
        let block = table.read_block(handle).unwrap();
        assert!(block.size() as u64 > handle.size * 2);
        let cached = table.read_block(handle).unwrap();
        assert!(Arc::ptr_eq(&block, &cached));
        assert_eq!(cache.used_bytes(), block.size());
    }

    /// Replaces the first data block's stored bytes with `payload`, padded
    /// into the same slot by moving its trailer, and gives it a valid CRC.
    /// Returns the error from reading that block.
    fn read_forged(payload: &[u8], ty: u8) -> ferrite_core::Error {
        // One data block with plenty of room for the payloads used here.
        let data = with_values(1, |_| noise(2048, 3));
        let fs = MemFs::new();
        write_table(&fs, &data, CompressionType::None);
        let mut bytes = file_bytes(&fs);
        let footer =
            Footer::decode(bytes[bytes.len() - FOOTER_SIZE..].try_into().unwrap()).unwrap();
        let table = open()(&fs);
        let old = data_handles(&table)[0];
        assert!(payload.len() <= old.size as usize);

        // Rebuild the index to point at the shorter block.
        let handle = BlockHandle {
            offset: old.offset,
            size: payload.len() as u64,
        };
        let seal = |bytes: &mut [u8], h: BlockHandle, ty: u8| {
            let (start, end) = (h.offset as usize, (h.offset + h.size) as usize);
            let crc = checksum::mask(checksum::extend(
                checksum::crc32c(&bytes[start..end]),
                &[ty],
            ));
            bytes[end] = ty;
            bytes[end + 1..end + BLOCK_TRAILER_SIZE].copy_from_slice(&crc.to_le_bytes());
        };
        bytes[..payload.len()].copy_from_slice(payload);
        seal(&mut bytes, handle, ty);
        let mut encoded = Vec::new();
        handle.encode_to(&mut encoded);
        let mut index = BlockBuilder::new(1);
        index.add(&data[0].0, &encoded);
        let index = index.finish();
        bytes.truncate(bytes.len() - FOOTER_SIZE);
        let index_handle = BlockHandle {
            offset: bytes.len() as u64,
            size: index.len() as u64,
        };
        bytes.extend_from_slice(&index);
        bytes.extend_from_slice(&[0; BLOCK_TRAILER_SIZE]);
        seal(&mut bytes, index_handle, 0);
        let footer = Footer {
            index: index_handle,
            ..footer
        };
        bytes.extend_from_slice(&footer.encode());
        let mut w = fs.create(Path::new(PATH)).unwrap();
        w.append(&bytes).unwrap();
        w.sync().unwrap();

        let table = open()(&fs);
        let err = table.seek_entry(&data[0].0).unwrap_err();
        let mut it = table.iter();
        it.seek_to_first();
        assert!(!it.valid());
        assert!(it.status().unwrap_err().is_corruption());
        err
    }

    #[test]
    fn bad_payloads_with_a_valid_crc_are_corruption() {
        let mut block = BlockBuilder::new(16);
        block.add(&ik(b"k", 1), &[b'v'; 600]);
        let good = compress(&block.finish()).unwrap();
        let len = u32::from_le_bytes(good[..4].try_into().unwrap());
        let with_len = |n: u32| [&n.to_le_bytes()[..], &good[4..]].concat();

        let mut cases = vec![
            with_len(u32::MAX),
            with_len(MAX_DECOMPRESSED_SIZE as u32 + 1),
            // Under the absolute limit, but more than this input can expand to.
            with_len(1 << 20),
            with_len(len + 1),
            with_len(len - 1),
            with_len(0),
            [&100u32.to_le_bytes()[..], &[0xff; 64]].concat(),
            // A match that points before the start of the output.
            [&100u32.to_le_bytes()[..], &[0x10, b'a', 0xff, 0xff, 0x00]].concat(),
        ];
        cases.extend((0..good.len()).map(|cut| good[..cut].to_vec()));
        for payload in &cases {
            let e = read_forged(payload, 1);
            assert!(e.is_corruption(), "{payload:?}: {e}");
        }
        assert!(read_forged(&good, 9).is_corruption(), "unknown type");
    }

    #[test]
    fn compressed_index_block_is_rejected() {
        let fs = MemFs::new();
        write_table(&fs, &entries(10), CompressionType::None);
        let mut bytes = file_bytes(&fs);
        let footer =
            Footer::decode(bytes[bytes.len() - FOOTER_SIZE..].try_into().unwrap()).unwrap();
        let (start, end) = (
            footer.index.offset as usize,
            (footer.index.offset + footer.index.size) as usize,
        );
        let crc = checksum::mask(checksum::extend(checksum::crc32c(&bytes[start..end]), &[1]));
        bytes[end] = 1;
        bytes[end + 1..end + BLOCK_TRAILER_SIZE].copy_from_slice(&crc.to_le_bytes());
        let mut w = fs.create(Path::new(PATH)).unwrap();
        w.append(&bytes).unwrap();
        w.sync().unwrap();
        let e = Table::open(fs.open_random_access(Path::new(PATH)).unwrap(), 7).unwrap_err();
        assert!(
            e.is_corruption() && e.to_string().contains("compressed index"),
            "{e}"
        );
    }

    proptest! {
        #[test]
        fn decompress_never_panics(
            len in 0u32..100_000,
            data in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let stored = [&len.to_le_bytes()[..], &data].concat();
            if let Ok(out) = decompress(&stored) {
                prop_assert_eq!(out.len(), len as usize);
            }
        }
    }
}
