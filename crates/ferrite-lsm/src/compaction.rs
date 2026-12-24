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

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use ferrite_core::fs::{FileSystem, WritableFile};
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::{ParsedInternalKey, encode_internal_key};
use ferrite_core::{Error, InternalKey, Result, SeqNo, ValueKind};
use ferrite_sstable::{TableBuilder, TableOptions};

use crate::NUM_LEVELS;
use crate::blob_cache::BlobCache;
use crate::blob_file::{BlobFileBuilder, BlobPointer};
use crate::db::separates;
use crate::filename::FileKind;
use crate::merge::{BoxedIter, MergingIterator};
use crate::options::Options;
use crate::table_cache::TableCache;
use crate::version_edit::{BlobFileMetaData, FileMetaData, VersionEdit};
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
    /// Blob files, by number with their recorded sizes, whose values this
    /// compaction rewrites into new blob files instead of copying their
    /// pointers (blob garbage collection).
    pub(crate) relocate: BTreeMap<u64, u64>,
    /// Picked for blob garbage collection rather than because a level is
    /// over its limit. Such a compaction always rewrites its inputs.
    pub(crate) forced_blob_gc: bool,
    /// Separation is off and an input holds value pointers, which this
    /// compaction puts back inline. Such a compaction rewrites its inputs.
    inline_blobs: bool,
}

/// What a merge wrote, and what it made garbage.
#[derive(Debug, Default)]
pub(crate) struct Merged {
    /// New tables, in key order.
    pub(crate) tables: Vec<FileMetaData>,
    /// New blob files holding relocated values.
    pub(crate) blobs: Vec<BlobFileMetaData>,
    /// Record bytes that no output references any more, per older blob
    /// file: pointers dropped by the merge, and values relocated or inlined.
    pub(crate) garbage: BTreeMap<u64, u64>,
    /// Record bytes of the values read back from blob files to be relocated
    /// or inlined.
    pub(crate) relocated_bytes: u64,
    /// Key ranges merged in parallel; 0 if the compaction was not split.
    pub(crate) subcompactions: u64,
}

impl Merged {
    /// Adds the output of the next key range.
    fn append(&mut self, next: Merged) {
        self.tables.extend(next.tables);
        self.blobs.extend(next.blobs);
        for (number, bytes) in next.garbage {
            let sum = self.garbage.entry(number).or_default();
            *sum = sum.saturating_add(bytes);
        }
        self.relocated_bytes += next.relocated_bytes;
    }
}

/// User keys from `start` (inclusive) to `end` (exclusive), unbounded where
/// `None`. Bounds are user keys so that all versions of a key are in one
/// range.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct KeyRange {
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
}

impl KeyRange {
    fn is_past_end(&self, user_key: &[u8]) -> bool {
        self.end.as_deref().is_some_and(|end| user_key >= end)
    }

    fn overlaps(&self, f: &FileMetaData) -> bool {
        !self.is_past_end(f.smallest.user_key())
            && self
                .start
                .as_deref()
                .is_none_or(|start| f.largest.user_key() >= start)
    }
}

/// Most anchors taken from one input table when splitting a compaction.
const ANCHORS_PER_TABLE: usize = 128;

/// Boundaries that cut the keys described by `anchors` into ranges of similar
/// weight: at most `max_ranges`, and at most one per `min_weight`. An anchor
/// is a user key and the weight of the data that ends at it. Boundaries are
/// strictly increasing and lie after `smallest` and before `largest`, the
/// bounds of all the data, where a cut could only make an almost empty range.
fn split_points(
    mut anchors: Vec<(Vec<u8>, u64)>,
    smallest: &[u8],
    largest: &[u8],
    max_ranges: usize,
    min_weight: u64,
) -> Vec<Vec<u8>> {
    anchors.sort_unstable();
    let total: u128 = anchors.iter().map(|a| u128::from(a.1)).sum();
    let ranges = (total / u128::from(min_weight.max(1))).min(max_ranges as u128);
    let mut points: Vec<Vec<u8>> = Vec::new();
    let mut sum = 0u128;
    // The boundary being looked for ends the first `next / ranges` of the
    // weight.
    let mut next = 1;
    for (key, weight) in anchors {
        if next >= ranges {
            break;
        }
        sum += u128::from(weight);
        if sum * ranges < total * next {
            continue;
        }
        let previous = points.last().map_or(smallest, Vec::as_slice);
        if key.as_slice() <= previous || key.as_slice() >= largest {
            continue;
        }
        points.push(key);
        // One heavy key may pass several targets.
        next = sum * ranges / total + 1;
    }
    points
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

/// Picks the level furthest over its limit, if any is; failing that, a
/// forced blob garbage collection (see [`pick_forced_blob_gc`]).
pub(crate) fn pick(
    version: &Version,
    opts: &Options,
    pointers: &CompactPointers,
) -> Option<Compaction> {
    pick_by_size(version, opts, pointers).or_else(|| pick_forced_blob_gc(version, opts))
}

/// The blob files whose values a compaction relocates: the oldest
/// `blob_gc_age_cutoff` fraction, rounded down, by file number (numbers grow
/// with time). While separation is off it is every blob file: no value
/// [`separates`] then, so each relocated value goes back inline, and no new
/// blob file is written.
fn age_cutoff_files(version: &Version, opts: &Options) -> BTreeMap<u64, u64> {
    let n = version.blob_files.len();
    let count = if opts.blob_value_threshold.is_none() {
        n
    } else {
        // `as` saturates, and the ratio is validated to `0..=1`.
        ((n as f64 * opts.blob_gc_age_cutoff) as usize).min(n)
    };
    version
        .blob_files
        .values()
        .take(count)
        .map(|b| (b.meta.number, b.meta.file_size))
        .collect()
}

/// A compaction of the shallowest table that references a blob file with
/// too much garbage, and of what it overlaps one level down. The candidates
/// are the oldest blob files within `blob_gc_age_cutoff`, and at least the
/// oldest one, whose estimated garbage exceeds `blob_gc_force_threshold` of
/// their size. A file referenced only from the bottom level is skipped: the
/// bottom level is never compacted. Each such compaction relocates every
/// value its inputs hold in the file, so the number of tables above the
/// bottom that reference it shrinks each time, and picking stops.
fn pick_forced_blob_gc(version: &Version, opts: &Options) -> Option<Compaction> {
    opts.blob_value_threshold?;
    let mut relocate = age_cutoff_files(version, opts);
    let candidates = relocate.len().max(1);
    for b in version.blob_files.values().take(candidates) {
        let size = b.meta.file_size;
        if b.garbage_bytes as f64 <= opts.blob_gc_force_threshold * size as f64 {
            continue;
        }
        let number = b.meta.number;
        for level in 0..NUM_LEVELS - 1 {
            let files = &version.files[level];
            let Some(f) = files
                .iter()
                .find(|f| f.blob_refs.binary_search(&number).is_ok())
            else {
                continue;
            };
            // As in a size-triggered pick, L0 goes down all at once.
            let inputs = if level == 0 {
                files.clone()
            } else {
                vec![Arc::clone(f)]
            };
            relocate.insert(number, size);
            let mut c = with_overlaps(version, level, inputs);
            c.relocate = relocate;
            c.forced_blob_gc = true;
            return Some(c);
        }
    }
    None
}

/// Picks the level furthest over its limit, if any is.
fn pick_by_size(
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
    let mut c = with_overlaps(version, level, inputs);
    c.relocate = age_cutoff_files(version, opts);
    // Otherwise a trivial move could carry pointers to the bottom level,
    // where they might never be inlined.
    c.inline_blobs =
        opts.blob_value_threshold.is_none() && c.inputs.iter().any(|f| !f.blob_refs.is_empty());
    Some(c)
}

/// A compaction of `inputs` at `level` with the files they overlap below.
fn with_overlaps(version: &Version, level: usize, inputs: Vec<Arc<FileMetaData>>) -> Compaction {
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
    Compaction {
        level,
        inputs,
        next_inputs,
        deeper,
        smallest_snapshot: SeqNo::ZERO,
        relocate: BTreeMap::new(),
        forced_blob_gc: false,
        inline_blobs: false,
    }
}

impl Compaction {
    /// A single file with nothing to merge with can just change level,
    /// unless it was picked to have its blob values rewritten. (Size-picked
    /// moves keep their pointers, because relocating would cost a full
    /// rewrite, except while separation is off.)
    pub(crate) fn is_trivial_move(&self) -> bool {
        self.inputs.len() == 1
            && self.next_inputs.is_empty()
            && !self.forced_blob_gc
            && !self.inline_blobs
    }

    /// The key ranges to merge separately: they are in order, do not
    /// overlap, and cover every key. See `docs/SUBCOMPACTION.md`.
    fn ranges(&self, opts: &Options, tables: &TableCache) -> Result<Vec<KeyRange>> {
        let whole = vec![KeyRange::default()];
        if opts.max_subcompactions <= 1 {
            return Ok(whole);
        }
        let files = || self.inputs.iter().chain(&self.next_inputs);
        // Input tables naming each blob file that is to be relocated.
        let mut sharers: BTreeMap<u64, u64> = BTreeMap::new();
        for r in files().flat_map(|f| &f.blob_refs) {
            if self.relocate.contains_key(r) {
                *sharers.entry(*r).or_default() += 1;
            }
        }
        // Bytes to read for a table: its own, and its share of those blob
        // files. An estimate, used only for balance.
        let cost = |f: &FileMetaData| {
            let blobs = f.blob_refs.iter().filter_map(|r| {
                let size = self.relocate.get(r)?;
                Some(size / sharers.get(r)?)
            });
            blobs.fold(f.file_size, u64::saturating_add)
        };
        let total = files().fold(0u64, |sum, f| sum.saturating_add(cost(f)));
        if total / 2 < opts.target_file_size {
            return Ok(whole);
        }
        let mut anchors = Vec::new();
        for f in files() {
            let cost = u128::from(cost(f));
            let size = u128::from(f.file_size.max(1));
            for (key, bytes) in tables.get(f.number)?.key_anchors(ANCHORS_PER_TABLE)? {
                let user_key = ParsedInternalKey::parse(&key)
                    .ok_or_else(|| Error::corruption("malformed index key during compaction"))?
                    .user_key
                    .to_vec();
                let weight = u128::from(bytes) * cost / size;
                anchors.push((user_key, u64::try_from(weight).unwrap_or(u64::MAX)));
            }
        }
        let (a, b) = (key_range(&self.inputs), key_range(&self.next_inputs));
        let (smallest, largest) = if self.next_inputs.is_empty() {
            a
        } else {
            (a.0.min(b.0), a.1.max(b.1))
        };
        let points = split_points(
            anchors,
            smallest,
            largest,
            opts.max_subcompactions,
            opts.target_file_size,
        );
        let mut ranges = whole;
        for point in points {
            let last = ranges.last_mut().expect("never empty");
            last.end = Some(point.clone());
            ranges.push(KeyRange {
                start: Some(point),
                end: None,
            });
        }
        Ok(ranges)
    }

    /// Whether no level below the output may hold `user_key`.
    fn is_bottom_for(&self, user_key: &[u8]) -> bool {
        !self
            .deeper
            .iter()
            .any(|f| f.smallest.user_key() <= user_key && user_key <= f.largest.user_key())
    }

    /// The edit that replaces the inputs with `outputs`. Blob files that it
    /// leaves unreferenced are deleted by `VersionSet::log_and_apply`.
    pub(crate) fn edit(&self, outputs: Merged) -> VersionEdit {
        let deleted = |level: usize| move |f: &Arc<FileMetaData>| (level, f.number);
        VersionEdit {
            deleted_files: self
                .inputs
                .iter()
                .map(deleted(self.level))
                .chain(self.next_inputs.iter().map(deleted(self.level + 1)))
                .collect(),
            new_files: outputs
                .tables
                .into_iter()
                .map(|f| (self.level + 1, f))
                .collect(),
            new_blob_files: outputs.blobs,
            blob_garbage: outputs
                .garbage
                .into_iter()
                .filter(|&(_, bytes)| bytes > 0)
                .collect(),
            ..VersionEdit::default()
        }
    }

    /// The edit that moves the single input down a level.
    pub(crate) fn trivial_move_edit(&self) -> VersionEdit {
        self.edit(Merged {
            tables: vec![(*self.inputs[0]).clone()],
            ..Merged::default()
        })
    }

    /// The largest user key taken from `level`.
    pub(crate) fn pointer(&self) -> Vec<u8> {
        key_range(&self.inputs).1.to_vec()
    }
}

/// Input entries merged between checks for a cancelled merge.
const STOP_CHECK_INTERVAL: usize = 4096;

/// Writes the sorted output of a compaction, starting a new file once the
/// current one has reached the target size and the user key changes. All
/// versions of a key go to one file, because a read searches only one file
/// per level below L0, so a key with many retained versions can make a file
/// much larger than the target.
///
/// The callbacks are shared by the threads of a split compaction.
pub(crate) struct Outputs<'a> {
    pub(crate) fs: &'a dyn FileSystem,
    pub(crate) dir: &'a Path,
    pub(crate) opts: &'a Options,
    /// Reserves a number for the next output file. It must protect the
    /// number from obsolete-file cleanup before returning, because the file
    /// is created right after.
    pub(crate) new_file_number: &'a (dyn Fn() -> u64 + Sync),
    /// Polled before each output file and every [`STOP_CHECK_INTERVAL`]
    /// input entries; once it returns true the merge fails and its outputs
    /// are removed.
    pub(crate) stop: &'a (dyn Fn() -> bool + Sync),
    /// Reads the values that `Compaction::relocate` selects. Their blob
    /// files stay on disk throughout: the inputs reference them in the
    /// current version, and only the compaction thread removes references.
    pub(crate) blobs: &'a BlobCache,
}

impl Outputs<'_> {
    /// Merges the inputs of `c` into new tables, and relocated values into
    /// new blob files, on several threads if `Options::max_subcompactions`
    /// allows. Each file is synced, but its directory entry is not. On
    /// failure the new files are removed, those of every range.
    pub(crate) fn merge(&self, c: &Compaction, tables: &TableCache) -> Result<Merged> {
        let ranges = c.ranges(self.opts, tables)?;
        let created = Mutex::new(Vec::new());
        let result = match ranges.as_slice() {
            [range] => self.merge_range(c, tables, range, self.stop, &created),
            ranges => self.merge_parallel(c, tables, ranges, &created),
        };
        if result.is_err() {
            for kind in lock(&created).drain(..) {
                let _ = self.fs.remove_file(&self.dir.join(kind.file_name()));
            }
        }
        result
    }

    /// Merges each range on its own thread, one of them this one, and joins
    /// the outputs in key order. The first failure stops the other ranges
    /// and is the one returned.
    fn merge_parallel(
        &self,
        c: &Compaction,
        tables: &TableCache,
        ranges: &[KeyRange],
        created: &Mutex<Vec<FileKind>>,
    ) -> Result<Merged> {
        let aborted = AtomicBool::new(false);
        let stop = || aborted.load(Ordering::Relaxed) || (self.stop)();
        let next = AtomicUsize::new(0);
        let first_error = Mutex::new(None);
        let done: Mutex<Vec<Option<Merged>>> = Mutex::new(ranges.iter().map(|_| None).collect());
        // Takes ranges until none is left, so that a thread that could not
        // be started costs time only.
        let work = || {
            let _guard = AbortOnPanic(&aborted);
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(range) = ranges.get(i) else {
                    return;
                };
                match self.merge_range(c, tables, range, &stop, created) {
                    Ok(merged) => lock(&done)[i] = Some(merged),
                    Err(e) => {
                        // Recorded before the flag is set, so the others'
                        // "cancelled" errors cannot take its place.
                        lock(&first_error).get_or_insert(e);
                        aborted.store(true, Ordering::Relaxed);
                        return;
                    }
                }
            }
        };
        // Joins every thread; if one panicked, so does this.
        std::thread::scope(|s| {
            for _ in 1..ranges.len() {
                let thread = std::thread::Builder::new().name("ferrite-subcompact".to_owned());
                if thread.spawn_scoped(s, work).is_err() {
                    break;
                }
            }
            work();
        });
        if let Some(e) = lock(&first_error).take() {
            return Err(e);
        }
        let mut out = Merged {
            subcompactions: ranges.len() as u64,
            ..Merged::default()
        };
        for merged in lock(&done).drain(..) {
            out.append(merged.expect("every range succeeded"));
        }
        Ok(out)
    }

    /// Reserves a number and creates the file.
    fn create(
        &self,
        kind: fn(u64) -> FileKind,
        stop: &dyn Fn() -> bool,
        created: &Mutex<Vec<FileKind>>,
    ) -> Result<(u64, Box<dyn WritableFile>)> {
        if stop() {
            return Err(cancelled());
        }
        let number = (self.new_file_number)();
        let file = self.fs.create(&self.dir.join(kind(number).file_name()))?;
        lock(created).push(kind(number));
        Ok((number, file))
    }

    /// Merges the input entries within `range`, adding the files it creates
    /// to `created`.
    fn merge_range(
        &self,
        c: &Compaction,
        tables: &TableCache,
        range: &KeyRange,
        stop: &dyn Fn() -> bool,
        created: &Mutex<Vec<FileKind>>,
    ) -> Result<Merged> {
        let mut children: Vec<BoxedIter> = Vec::new();
        for f in c.inputs.iter().chain(&c.next_inputs) {
            if range.overlaps(f) {
                let table = tables.get(f.number)?;
                children.push(Box::new(table.iter_without_filling_cache()));
            }
        }
        let mut input = MergingIterator::new(children);
        match &range.start {
            None => input.seek_to_first(),
            // Sorts before every version of `start`.
            Some(start) => input.seek(InternalKey::for_lookup(start, SeqNo::MAX).as_bytes()),
        }

        let table_opts = TableOptions {
            block_size: self.opts.block_size,
            bloom_bits_per_key: self.opts.bloom_bits_per_key,
            compression: self.opts.compression,
            ..TableOptions::default()
        };
        let mut out = Merged::default();
        // The open output, and the blob files its pointers name so far.
        let mut open: Option<(u64, TableBuilder, BTreeSet<u64>)> = None;
        // The open blob file for relocated values.
        let mut blob_out: Option<(u64, BlobFileBuilder)> = None;
        let (mut key_buf, mut pointer_buf) = (Vec::new(), Vec::new());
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
            if seen.is_multiple_of(STOP_CHECK_INTERVAL) && stop() {
                return Err(cancelled());
            }
            let parsed = ParsedInternalKey::parse(input.key())
                .ok_or_else(|| Error::corruption("malformed key during compaction"))?;
            if range.is_past_end(parsed.user_key) {
                break;
            }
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
                if parsed.kind == ValueKind::BlobIndex {
                    let p = BlobPointer::decode(input.value())?;
                    add_garbage(&mut out.garbage, &p);
                }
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
                out.tables
                    .push(finish(number, builder, refs.into_iter().collect())?);
            }
            if open.is_none() {
                let (number, file) = self.create(FileKind::Table, stop, created)?;
                open = Some((number, TableBuilder::new(file, table_opts), BTreeSet::new()));
            }
            let (_, builder, refs) = open.as_mut().expect("opened above");
            let relocate = if parsed.kind == ValueKind::BlobIndex {
                let p = BlobPointer::decode(input.value())?;
                match c.relocate.get(&p.file_number) {
                    Some(&file_size) => Some((p, file_size)),
                    None => {
                        // Copied as it is; the output must list the blob
                        // file it names, or that file could be deleted
                        // under it.
                        refs.insert(p.file_number);
                        None
                    }
                }
            } else {
                None
            };
            match relocate {
                None => builder.add(input.key(), input.value())?,
                Some((old, file_size)) => {
                    // Same key and sequence number, so every snapshot reads
                    // the same value through the new pointer.
                    let value = self.blobs.read_pointer(&old, file_size, parsed.user_key)?;
                    out.relocated_bytes += old.size;
                    add_garbage(&mut out.garbage, &old);
                    key_buf.clear();
                    if separates(self.opts, parsed.user_key, &value) {
                        let full = blob_out
                            .as_ref()
                            .is_some_and(|(_, b)| b.size() >= self.opts.target_file_size);
                        if full {
                            let (number, b) = blob_out.take().expect("checked above");
                            out.blobs.push(finish_blob(number, b)?);
                        }
                        if blob_out.is_none() {
                            let (number, file) = self.create(FileKind::Blob, stop, created)?;
                            let b = BlobFileBuilder::new(file, number, self.opts.compression)?;
                            blob_out = Some((number, b));
                        }
                        let (number, b) = blob_out.as_mut().expect("opened above");
                        pointer_buf.clear();
                        b.add(parsed.user_key, &value)?.encode_to(&mut pointer_buf);
                        refs.insert(*number);
                        encode_internal_key(
                            &mut key_buf,
                            parsed.user_key,
                            parsed.seqno,
                            ValueKind::BlobIndex,
                        );
                        builder.add(&key_buf, &pointer_buf)?;
                    } else {
                        // Below the threshold now (or separation is off):
                        // the value goes back into the table.
                        encode_internal_key(
                            &mut key_buf,
                            parsed.user_key,
                            parsed.seqno,
                            ValueKind::Put,
                        );
                        builder.add(&key_buf, &value)?;
                    }
                }
            }
            if last_written != parsed.user_key {
                last_written.clear();
                last_written.extend_from_slice(parsed.user_key);
            }
            input.next();
        }
        input.status()?;
        if let Some((number, builder, refs)) = open {
            out.tables
                .push(finish(number, builder, refs.into_iter().collect())?);
        }
        // Synced like the tables, before the caller syncs the directory and
        // logs the edit that names them.
        if let Some((number, b)) = blob_out {
            out.blobs.push(finish_blob(number, b)?);
        }
        Ok(out)
    }
}

/// Stops the other ranges of a split compaction if this one panics.
struct AbortOnPanic<'a>(&'a AtomicBool);

impl Drop for AbortOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Counts a blob record that no output will reference.
fn add_garbage(garbage: &mut BTreeMap<u64, u64>, pointer: &BlobPointer) {
    let bytes = garbage.entry(pointer.file_number).or_default();
    *bytes = bytes.saturating_add(pointer.size);
}

/// Finishes (and syncs) a blob file of relocated values.
fn finish_blob(number: u64, builder: BlobFileBuilder) -> Result<BlobFileMetaData> {
    let props = builder.finish()?;
    Ok(BlobFileMetaData {
        number,
        file_size: props.file_size,
        record_count: props.record_count,
        value_bytes: props.value_bytes,
    })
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
        let (version, files, _) = run_split_merge(tables, smallest, bottom, opts);
        (version, files)
    }

    /// Like [`run_merge`], also returning how many ranges were merged in
    /// parallel.
    fn run_split_merge(
        tables: &[Vec<Entry>],
        smallest: u64,
        bottom: bool,
        opts: &Options,
    ) -> (Arc<Version>, Vec<Vec<Entry>>, u64) {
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
            relocate: BTreeMap::new(),
            forced_blob_gc: false,
            inline_blobs: false,
        };
        let cache = TableCache::new(fs.clone(), dir.to_path_buf(), 16, None);
        let blobs = BlobCache::new(fs.clone(), dir.to_path_buf(), 4);
        let versions = Mutex::new(versions);
        let outputs = Outputs {
            fs: fs.as_ref(),
            dir,
            opts,
            new_file_number: &|| lock(&versions).new_file_number(),
            stop: &|| false,
            blobs: &blobs,
        }
        .merge(&c, &cache)
        .unwrap();

        let mut files = Vec::new();
        assert!(outputs.blobs.is_empty() && outputs.garbage.is_empty());
        for f in &outputs.tables {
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
        let split = outputs.subcompactions;
        let mut versions = lock(&versions);
        // Rejected if two output files share a user key.
        versions.log_and_apply(c.edit(outputs)).unwrap();
        (versions.current(), files, split)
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
            subcompactions in 0usize..6,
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

            let mut opts = small_blocks(target);
            opts.max_subcompactions = subcompactions;
            let (_, files) = run_merge(&tables, smallest, bottom, &opts);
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

    fn points(anchors: &[(&str, u64)], max: usize, min: u64) -> Vec<String> {
        let anchors = anchors
            .iter()
            .map(|&(k, w)| (k.as_bytes().to_vec(), w))
            .collect();
        split_points(anchors, b"a", b"z", max, min)
            .into_iter()
            .map(|p| String::from_utf8(p).unwrap())
            .collect()
    }

    #[test]
    fn split_points_balance_the_weight() {
        let even = [("b", 10), ("d", 10), ("f", 10), ("z", 10)];
        assert_eq!(points(&even, 4, 1), ["b", "d", "f"]);
        assert_eq!(points(&even, 2, 1), ["d"]);
        assert!(points(&even, 1, 1).is_empty());
        assert!(points(&even, 0, 1).is_empty());
        assert!(points(&[], 4, 1).is_empty());
        // Two tables over the same keys, given one after the other.
        let two = [("d", 10), ("z", 10), ("e", 10), ("y", 10)];
        assert_eq!(points(&two, 2, 1), ["e"]);
    }

    #[test]
    fn split_points_respect_the_minimum_weight() {
        let even = [("b", 10), ("d", 10), ("f", 10), ("z", 10)];
        assert_eq!(points(&even, 4, 20), ["d"]);
        assert!(points(&even, 4, 21).is_empty());
        assert_eq!(points(&even, 4, 0).len(), 3, "0 is no minimum");
    }

    #[test]
    fn a_heavy_key_gives_one_split_point_and_the_ends_none() {
        assert_eq!(points(&[("b", 1), ("m", 90), ("z", 9)], 4, 1), ["m"]);
        assert_eq!(points(&[("m", 50), ("m", 50), ("z", 1)], 4, 1), ["m"]);
        assert!(points(&[("a", 90), ("z", 10)], 4, 1).is_empty());
        assert!(points(&[("b", 1), ("z", 99)], 4, 1).is_empty());
        let huge = [("b", u64::MAX), ("c", u64::MAX), ("z", u64::MAX)];
        assert_eq!(points(&huge, 3, 1), ["b", "c"]);
    }

    #[test]
    fn a_split_merge_writes_the_same_entries() {
        let mut tables: Vec<Vec<Entry>> = vec![Vec::new(); 3];
        for seq in 1..=3000u64 {
            let key = format!("k{:03}", seq * 7919 % 400).into_bytes();
            let kind = if seq % 5 == 0 {
                ValueKind::Delete
            } else {
                ValueKind::Put
            };
            tables[seq as usize % 3].push((key, seq, kind));
        }
        tables.iter_mut().for_each(|t| sort(t));
        for bottom in [false, true] {
            let mut opts = small_blocks(1024);
            let (_, one, split) = run_split_merge(&tables, 2000, bottom, &opts);
            assert_eq!(split, 0);
            opts.max_subcompactions = 4;
            let (_, four, split) = run_split_merge(&tables, 2000, bottom, &opts);
            assert_eq!(split, 4);
            assert_eq!(one.concat(), four.concat());
            // Too little input for a second range.
            opts.target_file_size = 1 << 20;
            assert_eq!(run_split_merge(&tables, 2000, bottom, &opts).2, 0);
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

    fn with_refs(f: Arc<FileMetaData>, refs: &[u64]) -> Arc<FileMetaData> {
        let mut f = (*f).clone();
        f.blob_refs = refs.to_vec();
        Arc::new(f)
    }

    fn blob_file(number: u64, garbage_bytes: u64) -> crate::version_set::BlobFile {
        crate::version_set::BlobFile {
            meta: BlobFileMetaData {
                number,
                file_size: 1000,
                record_count: 10,
                value_bytes: 900,
            },
            garbage_bytes,
        }
    }

    fn gc_opts(age_cutoff: f64, force: f64) -> Options {
        Options {
            blob_value_threshold: Some(8),
            blob_gc_age_cutoff: age_cutoff,
            blob_gc_force_threshold: force,
            ..opts()
        }
    }

    #[test]
    fn age_cutoff_takes_the_oldest_fraction_rounded_down() {
        let mut v = Version::default();
        for n in [10, 20, 30, 40, 50] {
            v.blob_files.insert(n, blob_file(n, 0));
        }
        v.files[0] = vec![file(1, 1, "a", "b"), file(2, 1, "a", "b")];
        let keys = |c: Compaction| c.relocate.keys().copied().collect::<Vec<_>>();
        let p = CompactPointers::default();
        assert_eq!(keys(pick(&v, &gc_opts(0.25, 1.0), &p).unwrap()), [10]);
        assert_eq!(keys(pick(&v, &gc_opts(0.5, 1.0), &p).unwrap()), [10, 20]);
        assert_eq!(keys(pick(&v, &gc_opts(0.1, 1.0), &p).unwrap()), [0u64; 0]);
        assert_eq!(keys(pick(&v, &gc_opts(1.0, 1.0), &p).unwrap()).len(), 5);
        // Separation off: every file, whatever the cutoff, to be inlined.
        let off = Options {
            blob_value_threshold: None,
            ..gc_opts(0.0, 0.0)
        };
        assert_eq!(keys(pick(&v, &off, &p).unwrap()), [10, 20, 30, 40, 50]);
    }

    #[test]
    fn with_separation_off_a_table_with_pointers_is_not_moved_trivially() {
        let mut v = Version::default();
        v.blob_files.insert(5, blob_file(5, 0));
        v.files[1] = vec![with_refs(file(11, 1000, "a", "c"), &[5])];
        let p = CompactPointers::default();
        let off = Options {
            blob_value_threshold: None,
            ..gc_opts(0.0, 1.0)
        };
        assert!(!pick(&v, &off, &p).unwrap().is_trivial_move());
        assert!(pick(&v, &gc_opts(0.0, 1.0), &p).unwrap().is_trivial_move());
        v.files[1] = vec![file(11, 1000, "a", "c")];
        assert!(pick(&v, &off, &p).unwrap().is_trivial_move());
    }

    #[test]
    fn garbage_past_the_threshold_forces_the_shallowest_referencing_table() {
        let mut v = Version::default();
        v.blob_files.insert(5, blob_file(5, 600));
        v.blob_files.insert(6, blob_file(6, 900));
        v.files[2] = vec![
            with_refs(file(11, 1, "a", "c"), &[6]),
            with_refs(file(12, 1, "d", "f"), &[5, 6]),
        ];
        v.files[3] = vec![with_refs(file(13, 1, "a", "z"), &[5])];
        let p = CompactPointers::default();
        assert!(
            pick(&v, &gc_opts(0.25, 0.6), &p).is_none(),
            "600 is not past 0.6"
        );
        let c = pick(&v, &gc_opts(0.25, 0.5), &p).unwrap();
        assert!(c.forced_blob_gc);
        assert_eq!((c.level, numbers(&c.inputs)), (2, vec![12]));
        assert_eq!(numbers(&c.next_inputs), [13]);
        assert!(c.relocate.contains_key(&5));
        assert!(
            !c.relocate.contains_key(&6),
            "only the oldest is a candidate"
        );

        // Even alone, a forced pick is not a trivial move.
        v.files[3].clear();
        assert!(!pick(&v, &gc_opts(0.25, 0.5), &p).unwrap().is_trivial_move());

        // Referenced only from the bottom level: nothing to do, so the
        // compaction thread does not loop.
        v.files[2].clear();
        v.files[NUM_LEVELS - 1] = vec![with_refs(file(14, 1, "a", "z"), &[5, 6])];
        assert!(pick(&v, &gc_opts(1.0, 0.0), &p).is_none());

        // Off: never forced.
        v.files[1] = vec![with_refs(file(15, 1, "a", "z"), &[5])];
        let off = Options {
            blob_value_threshold: None,
            ..gc_opts(1.0, 0.0)
        };
        assert!(pick(&v, &off, &p).is_none());
        assert!(pick(&v, &gc_opts(1.0, 1.0), &p).is_none(), "1 turns it off");
        assert_eq!(
            numbers(&pick(&v, &gc_opts(0.0, 0.5), &p).unwrap().inputs),
            [15]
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
