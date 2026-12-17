//! Leveled compaction: deciding what to merge, and merging it.
//!
//! L0 holds flushed memtables, whose key ranges overlap. Every deeper level
//! is one sorted run split into files with disjoint ranges, each level
//! allowed `level_size_multiplier` times the bytes of the one above. A level
//! over its limit has one file (all files, for L0) merged with the files it
//! overlaps in the next level.
//!
//! Merging keeps every version a read at or after the compaction's
//! `smallest_snapshot` can see: all versions newer than it, and the newest
//! one at or below it. A tombstone that is the newest version at or below it
//! is also dropped once no deeper level could hold something it hides. Reads
//! already running are unaffected: a reader keeps the version it started
//! with, and so the old files.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use ferrite_core::fs::FileSystem;
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::ParsedInternalKey;
use ferrite_core::{Error, InternalKey, Result, SeqNo, ValueKind};
use ferrite_sstable::{TableBuilder, TableOptions};

use crate::NUM_LEVELS;
use crate::blob_file::BlobPointer;
use crate::filename::FileKind;
use crate::merge::{BoxedIter, MergingIterator};
use crate::options::Options;
use crate::table_cache::TableCache;
use crate::version_edit::{FileMetaData, VersionEdit};
use crate::version_set::Version;

/// For each level, the largest user key compacted out of it so far, so that
/// successive compactions walk the whole key space. Not persisted.
pub(crate) type CompactPointers = [Vec<u8>; NUM_LEVELS];

/// A chosen compaction from `level` into `level + 1`.
#[derive(Debug)]
pub(crate) struct Compaction {
    pub(crate) level: usize,
    /// Input files at `level`.
    pub(crate) inputs: Vec<Arc<FileMetaData>>,
    /// Files at `level + 1` whose ranges overlap `inputs`.
    pub(crate) next_inputs: Vec<Arc<FileMetaData>>,
    /// Files below `level + 1`, which hold older data than the inputs.
    deeper: Vec<Arc<FileMetaData>>,
    /// No read of the output will use a sequence number below this. Zero,
    /// which discards nothing, until the caller of [`pick`] sets it.
    pub(crate) smallest_snapshot: SeqNo,
}

/// Byte limit of a level below L0.
fn level_limit(opts: &Options, level: usize) -> u64 {
    (1..level).fold(opts.max_bytes_for_level_base, |limit, _| {
        limit.saturating_mul(opts.level_size_multiplier)
    })
}

/// The smallest and largest user keys covered by `files` (not empty).
fn key_range(files: &[Arc<FileMetaData>]) -> (&[u8], &[u8]) {
    let smallest = files.iter().map(|f| f.smallest.user_key()).min();
    let largest = files.iter().map(|f| f.largest.user_key()).max();
    (smallest.unwrap_or_default(), largest.unwrap_or_default())
}

/// Picks the level furthest over its limit, if any is.
pub(crate) fn pick(
    version: &Version,
    opts: &Options,
    pointers: &CompactPointers,
) -> Option<Compaction> {
    let score = |level: usize| {
        let files = &version.files[level];
        if level == 0 {
            files.len() as f64 / opts.level0_file_compaction_trigger.max(1) as f64
        } else {
            let bytes: u64 = files.iter().map(|f| f.file_size).sum();
            bytes as f64 / level_limit(opts, level).max(1) as f64
        }
    };
    // The bottom level has nowhere to go.
    let level = (0..NUM_LEVELS - 1)
        .filter(|&l| !version.files[l].is_empty() && score(l) >= 1.0)
        .max_by(|&a, &b| score(a).total_cmp(&score(b)))?;

    let files = &version.files[level];
    let inputs = if level == 0 {
        // L0 files overlap each other, so an older one must never be left
        // above a newer one that moved down.
        files.clone()
    } else {
        let next = files
            .iter()
            .find(|f| f.largest.user_key() > pointers[level].as_slice())
            .unwrap_or(&files[0]);
        vec![Arc::clone(next)]
    };
    let (smallest, largest) = key_range(&inputs);
    let next_inputs = version.files[level + 1]
        .iter()
        .filter(|f| f.largest.user_key() >= smallest && f.smallest.user_key() <= largest)
        .cloned()
        .collect();
    let deeper = version.files[(level + 2).min(NUM_LEVELS)..]
        .iter()
        .flatten()
        .cloned()
        .collect();
    Some(Compaction {
        level,
        inputs,
        next_inputs,
        deeper,
        smallest_snapshot: SeqNo::ZERO,
    })
}

impl Compaction {
    /// A single file with nothing to merge with can just change level.
    pub(crate) fn is_trivial_move(&self) -> bool {
        self.inputs.len() == 1 && self.next_inputs.is_empty()
    }

    /// Whether no level below the output may hold `user_key`.
    fn is_bottom_for(&self, user_key: &[u8]) -> bool {
        !self
            .deeper
            .iter()
            .any(|f| f.smallest.user_key() <= user_key && user_key <= f.largest.user_key())
    }

    /// The edit that replaces the inputs with `outputs`.
    pub(crate) fn edit(&self, outputs: Vec<FileMetaData>) -> VersionEdit {
        let deleted = |level: usize| move |f: &Arc<FileMetaData>| (level, f.number);
        VersionEdit {
            deleted_files: self
                .inputs
                .iter()
                .map(deleted(self.level))
                .chain(self.next_inputs.iter().map(deleted(self.level + 1)))
                .collect(),
            new_files: outputs.into_iter().map(|f| (self.level + 1, f)).collect(),
            ..VersionEdit::default()
        }
    }

    /// The largest user key taken from `level`.
    pub(crate) fn pointer(&self) -> Vec<u8> {
        key_range(&self.inputs).1.to_vec()
    }
}

/// Input entries merged between checks of [`Outputs::stop`].
const STOP_CHECK_INTERVAL: usize = 4096;

/// Writes the sorted output of a compaction, starting a new file once the
/// current one has reached the target size and the user key changes. All
/// versions of a key go to one file, because a read searches only one file
/// per level below L0, so a key with many retained versions can make a file
/// much larger than the target.
pub(crate) struct Outputs<'a> {
    pub(crate) fs: &'a dyn FileSystem,
    pub(crate) dir: &'a Path,
    pub(crate) opts: &'a Options,
    /// Reserves a number for the next output file. It must protect the
    /// number from obsolete-file cleanup before returning, because the file
    /// is created right after.
    pub(crate) new_file_number: &'a mut dyn FnMut() -> u64,
    /// Polled before each output file and every [`STOP_CHECK_INTERVAL`]
    /// input entries; once it returns true the merge fails and its outputs
    /// are removed.
    pub(crate) stop: &'a dyn Fn() -> bool,
}

impl Outputs<'_> {
    /// Merges the inputs of `c` into new tables. Each table is synced, but
    /// its directory entry is not. On failure the new files are removed.
    pub(crate) fn merge(
        mut self,
        c: &Compaction,
        tables: &TableCache,
    ) -> Result<Vec<FileMetaData>> {
        let mut created = Vec::new();
        let result = self.try_merge(c, tables, &mut created);
        if result.is_err() {
            for number in created {
                let _ = self.fs.remove_file(&self.path(number));
            }
        }
        result
    }

    fn path(&self, number: u64) -> std::path::PathBuf {
        self.dir.join(FileKind::Table(number).file_name())
    }

    fn try_merge(
        &mut self,
        c: &Compaction,
        tables: &TableCache,
        created: &mut Vec<u64>,
    ) -> Result<Vec<FileMetaData>> {
        let mut children: Vec<BoxedIter> = Vec::new();
        for f in c.inputs.iter().chain(&c.next_inputs) {
            let table = tables.get(f.number)?;
            children.push(Box::new(table.iter_without_filling_cache()));
        }
        let mut input = MergingIterator::new(children);
        input.seek_to_first();

        let table_opts = TableOptions {
            block_size: self.opts.block_size,
            bloom_bits_per_key: self.opts.bloom_bits_per_key,
            compression: self.opts.compression,
            ..TableOptions::default()
        };
        let mut outputs = Vec::new();
        // The open output, and the blob files its pointers name so far.
        let mut open: Option<(u64, TableBuilder, BTreeSet<u64>)> = None;
        let smallest = c.smallest_snapshot.get();
        // The user key of the previous input entry, and that entry's sequence
        // number (`u64::MAX`, above any snapshot, if it had another key).
        let mut current_key: Option<Vec<u8>> = None;
        let mut last_seq_for_key = u64::MAX;
        // The user key of the last entry written.
        let mut last_written: Vec<u8> = Vec::new();
        let mut seen = 0usize;
        while input.valid() {
            seen += 1;
            if seen.is_multiple_of(STOP_CHECK_INTERVAL) && (self.stop)() {
                return Err(cancelled());
            }
            let parsed = ParsedInternalKey::parse(input.key())
                .ok_or_else(|| Error::corruption("malformed key during compaction"))?;
            // Versions of a key arrive newest first.
            if current_key.as_deref() != Some(parsed.user_key) {
                current_key = Some(parsed.user_key.to_vec());
                last_seq_for_key = u64::MAX;
            }
            let seq = parsed.seqno.get();
            let drop_entry = if last_seq_for_key <= smallest {
                // A newer version is visible to every read that could see
                // this one.
                true
            } else {
                // Every read sees this tombstone or something newer, and
                // there is nothing below the output for it to hide. What it
                // hides in the inputs is dropped by the case above.
                parsed.kind == ValueKind::Delete
                    && seq <= smallest
                    && c.is_bottom_for(parsed.user_key)
            };
            // Also for a dropped entry: the older versions a dropped
            // tombstone hides must be dropped too, or they would reappear.
            last_seq_for_key = seq;
            if drop_entry {
                input.next();
                continue;
            }
            // Split only between user keys: files in a level below L0 must
            // not share one.
            let full = open.as_ref().is_some_and(|(_, b, _)| {
                b.estimated_size() >= self.opts.target_file_size
                    && parsed.user_key != last_written.as_slice()
            });
            if full {
                let (number, builder, refs) = open.take().expect("checked above");
                outputs.push(finish(number, builder, refs.into_iter().collect())?);
            }
            if open.is_none() {
                if (self.stop)() {
                    return Err(cancelled());
                }
                let number = (self.new_file_number)();
                let file = self.fs.create(&self.path(number))?;
                created.push(number);
                open = Some((number, TableBuilder::new(file, table_opts), BTreeSet::new()));
            }
            let (_, builder, refs) = open.as_mut().expect("opened above");
            // Pointers are copied as they are; the output must list the blob
            // files they name, or those files could be deleted under it.
            if parsed.kind == ValueKind::BlobIndex {
                refs.insert(BlobPointer::decode(input.value())?.file_number);
            }
            builder.add(input.key(), input.value())?;
            if last_written != parsed.user_key {
                last_written.clear();
                last_written.extend_from_slice(parsed.user_key);
            }
            input.next();
        }
        input.status()?;
        if let Some((number, builder, refs)) = open {
            outputs.push(finish(number, builder, refs.into_iter().collect())?);
        }
        Ok(outputs)
    }
}

fn cancelled() -> Error {
    Error::from(std::io::Error::other("compaction cancelled by shutdown"))
}

/// Finishes a table and describes it for the MANIFEST. `blob_refs` are the
/// blob files that the table's value pointers name, in any order.
pub(crate) fn finish(
    number: u64,
    builder: TableBuilder,
    mut blob_refs: Vec<u64>,
) -> Result<FileMetaData> {
    let props = builder.finish()?;
    blob_refs.sort_unstable();
    blob_refs.dedup();
    Ok(FileMetaData {
        number,
        file_size: props.file_size,
        smallest: InternalKey::from_encoded(props.smallest)?,
        largest: InternalKey::from_encoded(props.largest)?,
        blob_refs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version_set::VersionSet;
    use ferrite_core::fs::MemFs;
    use proptest::collection::vec;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    fn file(number: u64, size: u64, smallest: &str, largest: &str) -> Arc<FileMetaData> {
        let key =
            |k: &str| InternalKey::new(k.as_bytes(), SeqNo::new(number).unwrap(), ValueKind::Put);
        Arc::new(FileMetaData {
            number,
            file_size: size,
            smallest: key(smallest),
            largest: key(largest),
            blob_refs: Vec::new(),
        })
    }

    fn numbers(files: &[Arc<FileMetaData>]) -> Vec<u64> {
        files.iter().map(|f| f.number).collect()
    }

    fn opts() -> Options {
        Options {
            level0_file_compaction_trigger: 2,
            max_bytes_for_level_base: 100,
            level_size_multiplier: 10,
            ..Options::default()
        }
    }

    #[test]
    fn nothing_to_do_within_limits() {
        let mut v = Version::default();
        v.files[0] = vec![file(1, 1000, "a", "b")];
        v.files[1] = vec![file(2, 99, "a", "z")];
        v.files[NUM_LEVELS - 1] = vec![file(3, u64::MAX, "a", "z")];
        assert!(pick(&v, &opts(), &Default::default()).is_none());
    }

    #[test]
    fn l0_takes_every_file_and_the_overlap_below() {
        let mut v = Version::default();
        v.files[0] = vec![file(1, 10, "c", "f"), file(2, 10, "e", "k")];
        v.files[1] = vec![
            file(3, 10, "a", "b"),
            file(4, 10, "d", "e"),
            file(5, 10, "k", "m"),
            file(6, 10, "n", "z"),
        ];
        let c = pick(&v, &opts(), &Default::default()).unwrap();
        assert_eq!(c.level, 0);
        assert_eq!(numbers(&c.inputs), [1, 2]);
        assert_eq!(numbers(&c.next_inputs), [4, 5]);
        assert!(!c.is_trivial_move());
    }

    #[test]
    fn deeper_levels_rotate_through_the_key_space() {
        let mut v = Version::default();
        v.files[1] = vec![file(1, 60, "a", "c"), file(2, 60, "d", "f")];
        let mut pointers = CompactPointers::default();
        let mut seen = Vec::new();
        for _ in 0..3 {
            let c = pick(&v, &opts(), &pointers).unwrap();
            assert!(c.is_trivial_move());
            seen.push(c.inputs[0].number);
            pointers[c.level] = c.pointer();
        }
        assert_eq!(seen, [1, 2, 1], "wraps around");
    }

    #[test]
    fn tombstones_survive_only_over_deeper_data() {
        let mut v = Version::default();
        v.files[0] = vec![file(1, 10, "a", "z"), file(2, 10, "a", "z")];
        v.files[3] = vec![file(3, 10, "d", "f")];
        let c = pick(&v, &opts(), &Default::default()).unwrap();
        assert!(!c.is_bottom_for(b"d"));
        assert!(!c.is_bottom_for(b"f"));
        assert!(c.is_bottom_for(b"c"));
        assert!(c.is_bottom_for(b"g"));
    }

    /// (user key, sequence number, kind). Values are derived from the first two.
    type Entry = (Vec<u8>, u64, ValueKind);

    fn value_of(key: &[u8], seq: u64, kind: ValueKind) -> Vec<u8> {
        match kind {
            ValueKind::Put => [key, b"@", seq.to_string().as_bytes()].concat(),
            ValueKind::Delete => Vec::new(),
            ValueKind::BlobIndex => unreachable!("these tests write no pointers"),
        }
    }

    /// Internal key order: user keys ascending, then newest first.
    fn sort(entries: &mut [Entry]) {
        entries.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    }

    /// Runs a real merge in memory. `tables` are the input files, each sorted
    /// and not empty. Returns the version set with the edit applied, and the
    /// entries of each output file.
    fn run_merge(
        tables: &[Vec<Entry>],
        smallest: u64,
        bottom: bool,
        opts: &Options,
    ) -> (Arc<Version>, Vec<Vec<Entry>>) {
        let fs = Arc::new(MemFs::new());
        let dir = Path::new("/db");
        fs.create_dir_all(dir).unwrap();
        let mut versions = VersionSet::create(fs.clone(), dir).unwrap();
        let table_opts = TableOptions {
            block_size: opts.block_size,
            ..TableOptions::default()
        };
        let mut edit = VersionEdit::default();
        let mut inputs = Vec::new();
        for entries in tables {
            let number = versions.new_file_number();
            let path = dir.join(FileKind::Table(number).file_name());
            let mut builder = TableBuilder::new(fs.create(&path).unwrap(), table_opts);
            for (key, seq, kind) in entries {
                let ikey = InternalKey::new(key, SeqNo::new(*seq).unwrap(), *kind);
                builder
                    .add(ikey.as_bytes(), &value_of(key, *seq, *kind))
                    .unwrap();
            }
            let meta = finish(number, builder, Vec::new()).unwrap();
            inputs.push(Arc::new(meta.clone()));
            edit.new_files.push((0, meta));
        }
        versions.log_and_apply(edit).unwrap();

        let deeper = if bottom {
            Vec::new()
        } else {
            vec![Arc::new(FileMetaData {
                number: u64::MAX,
                file_size: 1,
                smallest: InternalKey::new(b"", SeqNo::ZERO, ValueKind::Put),
                largest: InternalKey::new(&[0xff], SeqNo::ZERO, ValueKind::Put),
                blob_refs: Vec::new(),
            })]
        };
        let c = Compaction {
            level: 0,
            inputs,
            next_inputs: Vec::new(),
            deeper,
            smallest_snapshot: SeqNo::new(smallest).unwrap(),
        };
        let cache = TableCache::new(fs.clone(), dir.to_path_buf(), 16, None);
        let outputs = Outputs {
            fs: fs.as_ref(),
            dir,
            opts,
            new_file_number: &mut || versions.new_file_number(),
            stop: &|| false,
        }
        .merge(&c, &cache)
        .unwrap();

        let mut files = Vec::new();
        for f in &outputs {
            let mut it = cache.get(f.number).unwrap().iter();
            it.seek_to_first();
            let mut entries = Vec::new();
            while it.valid() {
                let p = ParsedInternalKey::parse(it.key()).unwrap();
                assert_eq!(it.value(), value_of(p.user_key, p.seqno.get(), p.kind));
                entries.push((p.user_key.to_vec(), p.seqno.get(), p.kind));
                it.next();
            }
            it.status().unwrap();
            files.push(entries);
        }
        // Rejected if two output files share a user key.
        versions.log_and_apply(c.edit(outputs)).unwrap();
        (versions.current(), files)
    }

    /// What a merge should keep, stated per key rather than as a scan.
    fn reference(input: &[Entry], smallest: u64, bottom: bool) -> Vec<Entry> {
        let mut by_key: BTreeMap<&[u8], Vec<&Entry>> = BTreeMap::new();
        for e in input {
            by_key.entry(&e.0).or_default().push(e);
        }
        let mut kept = Vec::new();
        for versions in by_key.values() {
            kept.extend(versions.iter().filter(|e| e.1 > smallest).copied().cloned());
            let base = versions
                .iter()
                .filter(|e| e.1 <= smallest)
                .max_by_key(|e| e.1);
            let base = base.filter(|e| !(bottom && e.2 == ValueKind::Delete));
            kept.extend(base.copied().cloned());
        }
        sort(&mut kept);
        kept
    }

    /// The newest version of `key` at or below `seq`.
    fn read(entries: &[Entry], key: &[u8], seq: u64) -> Option<(u64, ValueKind)> {
        entries
            .iter()
            .filter(|e| e.0 == key && e.1 <= seq)
            .map(|e| (e.1, e.2))
            .max_by_key(|e| e.0)
    }

    fn small_blocks(target_file_size: u64) -> Options {
        Options {
            block_size: 64,
            target_file_size,
            ..Options::default()
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn merge_matches_reference_and_preserves_reads(
            // The index gives the sequence number, so numbers are unique.
            writes in vec((0u8..4, any::<bool>(), 0usize..3), 1..60),
            smallest in 0u64..65,
            bottom in any::<bool>(),
            target in prop_oneof![Just(1u64), 40u64..300, Just(1 << 20)],
        ) {
            let mut tables: Vec<Vec<Entry>> = vec![Vec::new(); 3];
            let mut input: Vec<Entry> = Vec::new();
            for (i, &(key, delete, table)) in writes.iter().enumerate() {
                let kind = if delete { ValueKind::Delete } else { ValueKind::Put };
                let entry = (vec![b'a' + key], i as u64 + 1, kind);
                tables[table].push(entry.clone());
                input.push(entry);
            }
            tables.retain(|t| !t.is_empty());
            tables.iter_mut().for_each(|t| sort(t));

            let (_, files) = run_merge(&tables, smallest, bottom, &small_blocks(target));
            for pair in files.windows(2) {
                prop_assert!(pair[0].last().unwrap().0 < pair[1][0].0);
            }
            let output = files.concat();
            prop_assert_eq!(&output, &reference(&input, smallest, bottom));

            for key in 0u8..4 {
                let key = [b'a' + key];
                for seq in smallest..=smallest.max(writes.len() as u64 + 1) {
                    let mut before = read(&input, &key, seq);
                    let mut after = read(&output, &key, seq);
                    if bottom {
                        // Nothing is below, so a tombstone reads as absent.
                        before = before.filter(|e| e.1 == ValueKind::Put);
                        after = after.filter(|e| e.1 == ValueKind::Put);
                    }
                    prop_assert_eq!(before, after, "key {:?} at {}", key, seq);
                }
            }
        }
    }

    #[test]
    fn dropped_tombstone_takes_what_it_hides_with_it() {
        let input = vec![
            (b"k".to_vec(), 9, ValueKind::Delete),
            (b"k".to_vec(), 5, ValueKind::Put),
        ];
        let (version, files) =
            run_merge(std::slice::from_ref(&input), 10, true, &Options::default());
        assert!(files.is_empty());
        assert_eq!(version.num_files(), 0);
    }

    #[test]
    fn tombstone_newer_than_the_snapshot_keeps_what_it_hides() {
        let input = vec![
            (b"k".to_vec(), 9, ValueKind::Delete),
            (b"k".to_vec(), 5, ValueKind::Put),
        ];
        let (_, files) = run_merge(std::slice::from_ref(&input), 7, true, &Options::default());
        assert_eq!(files.concat(), input);
    }

    #[test]
    fn versions_of_a_key_are_never_split_across_files() {
        let mut input: Vec<Entry> = (1..=500)
            .map(|seq| (b"m".to_vec(), seq, ValueKind::Put))
            .collect();
        input.push((b"a".to_vec(), 501, ValueKind::Put));
        input.push((b"z".to_vec(), 502, ValueKind::Put));
        sort(&mut input);

        let opts = small_blocks(128);
        let (version, files) = run_merge(std::slice::from_ref(&input), 0, false, &opts);
        assert_eq!(files.concat(), input, "every version is kept");
        assert!(files.len() > 1, "the output was split");
        for pair in version.files[1].windows(2) {
            assert!(pair[0].largest.user_key() < pair[1].smallest.user_key());
        }
        assert!(
            version.files[1]
                .iter()
                .any(|f| f.file_size > 10 * opts.target_file_size),
            "the hot key overflows the target size"
        );
    }

    #[test]
    fn level_limits_grow_and_saturate() {
        assert_eq!(level_limit(&opts(), 1), 100);
        assert_eq!(level_limit(&opts(), 3), 10_000);
        let huge = Options {
            max_bytes_for_level_base: u64::MAX,
            ..opts()
        };
        assert_eq!(level_limit(&huge, 5), u64::MAX);
    }
}
