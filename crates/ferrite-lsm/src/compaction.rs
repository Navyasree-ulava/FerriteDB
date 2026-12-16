//! Leveled compaction: deciding what to merge, and merging it.
//!
//! L0 holds flushed memtables, whose key ranges overlap. Every deeper level
//! is one sorted run split into files with disjoint ranges, each level
//! allowed `level_size_multiplier` times the bytes of the one above. A level
//! over its limit has one file (all files, for L0) merged with the files it
//! overlaps in the next level.
//!
//! Merging keeps only the newest version of each key. That is safe because a
//! reader keeps the version it started with, and so the old files, and reads
//! at a sequence number no older than anything in them. A tombstone is also
//! dropped once no deeper level could hold something it hides.

use std::path::Path;
use std::sync::Arc;

use ferrite_core::fs::FileSystem;
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::ParsedInternalKey;
use ferrite_core::{Error, InternalKey, Result, ValueKind};
use ferrite_sstable::{TableBuilder, TableOptions};

use crate::NUM_LEVELS;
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

/// Writes the sorted output of a compaction, starting a new file whenever the
/// current one reaches the target size.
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
            ..TableOptions::default()
        };
        let mut outputs = Vec::new();
        let mut open: Option<(u64, TableBuilder)> = None;
        // The user key whose newest version has been dealt with.
        let mut last_user_key: Option<Vec<u8>> = None;
        let mut seen = 0usize;
        while input.valid() {
            seen += 1;
            if seen.is_multiple_of(STOP_CHECK_INTERVAL) && (self.stop)() {
                return Err(cancelled());
            }
            let parsed = ParsedInternalKey::parse(input.key())
                .ok_or_else(|| Error::corruption("malformed key during compaction"))?;
            // Versions of a key arrive newest first; the rest are obsolete.
            if last_user_key.as_deref() == Some(parsed.user_key) {
                input.next();
                continue;
            }
            last_user_key = Some(parsed.user_key.to_vec());
            if parsed.kind == ValueKind::Delete && c.is_bottom_for(parsed.user_key) {
                input.next();
                continue;
            }
            // Each entry written is a new user key, so any point is a safe
            // place to split: files in a level never share a key.
            let full = open
                .as_ref()
                .is_some_and(|(_, b)| b.estimated_size() >= self.opts.target_file_size);
            if full {
                let (number, builder) = open.take().expect("checked above");
                outputs.push(finish(number, builder)?);
            }
            if open.is_none() {
                if (self.stop)() {
                    return Err(cancelled());
                }
                let number = (self.new_file_number)();
                let file = self.fs.create(&self.path(number))?;
                created.push(number);
                open = Some((number, TableBuilder::new(file, table_opts)));
            }
            let (_, builder) = open.as_mut().expect("opened above");
            builder.add(input.key(), input.value())?;
            input.next();
        }
        input.status()?;
        if let Some((number, builder)) = open {
            outputs.push(finish(number, builder)?);
        }
        Ok(outputs)
    }
}

fn cancelled() -> Error {
    Error::from(std::io::Error::other("compaction cancelled by shutdown"))
}

/// Finishes a table and describes it for the MANIFEST.
pub(crate) fn finish(number: u64, builder: TableBuilder) -> Result<FileMetaData> {
    let props = builder.finish()?;
    Ok(FileMetaData {
        number,
        file_size: props.file_size,
        smallest: InternalKey::from_encoded(props.smallest)?,
        largest: InternalKey::from_encoded(props.largest)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrite_core::{SeqNo, ValueKind};

    fn file(number: u64, size: u64, smallest: &str, largest: &str) -> Arc<FileMetaData> {
        let key =
            |k: &str| InternalKey::new(k.as_bytes(), SeqNo::new(number).unwrap(), ValueKind::Put);
        Arc::new(FileMetaData {
            number,
            file_size: size,
            smallest: key(smallest),
            largest: key(largest),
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
