//! Reading SSTables.

use std::sync::Arc;

use ferrite_cache::CacheKey;
use ferrite_core::fs::RandomAccessFile;
use ferrite_core::iter::InternalIterator;
use ferrite_core::{Error, Result, checksum};

use crate::block::{Block, BlockIter};
use crate::bloom::Filter;
use crate::compression;
use crate::footer::{FOOTER_SIZE, Footer};
use crate::{BLOCK_TRAILER_SIZE, BlockCache, BlockHandle, CompressionType, FILTER_NAME};

/// An open, immutable table.
#[derive(Debug)]
pub struct Table {
    file: Arc<dyn RandomAccessFile>,
    file_number: u64,
    index: Arc<Block>,
    filter: Option<Filter>,
    cache: Option<Arc<BlockCache>>,
    /// End of the data/meta region (where the footer starts).
    data_end: u64,
}

impl Table {
    /// Opens a table: validates the footer and loads the index and filter.
    pub fn open(file: Arc<dyn RandomAccessFile>, file_number: u64) -> Result<Arc<Table>> {
        Self::open_cached(file, file_number, None)
    }

    /// Like [`Table::open`], keeping data blocks it reads in `cache`.
    /// `file_number` must identify this file's contents among all users of
    /// the cache.
    pub fn open_cached(
        file: Arc<dyn RandomAccessFile>,
        file_number: u64,
        cache: Option<Arc<BlockCache>>,
    ) -> Result<Arc<Table>> {
        let size = file.size();
        if size < FOOTER_SIZE as u64 {
            return Err(Error::corruption(format!(
                "table {file_number} is too short"
            )));
        }
        let data_end = size - FOOTER_SIZE as u64;
        let mut buf = [0u8; FOOTER_SIZE];
        file.read_exact_at(&mut buf, data_end)?;
        let footer = Footer::decode(&buf)?;
        let index = read_block(file.as_ref(), file_number, data_end, footer.index)?;
        let filter = read_filter(file.as_ref(), file_number, data_end, footer.metaindex)?;
        Ok(Arc::new(Table {
            file,
            file_number,
            index,
            filter,
            cache,
            data_end,
        }))
    }

    #[cfg(test)]
    pub(crate) fn index_for_test(&self) -> &Arc<Block> {
        &self.index
    }

    /// The file number this table was opened with.
    pub fn file_number(&self) -> u64 {
        self.file_number
    }

    /// `false` means the table certainly holds no version of `user_key`.
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        self.filter.as_ref().is_none_or(|f| f.may_contain(user_key))
    }

    /// Returns one data block, from the cache or read and verified.
    pub fn read_block(&self, handle: BlockHandle) -> Result<Arc<Block>> {
        self.block(handle, true)
    }

    fn block(&self, handle: BlockHandle, fill_cache: bool) -> Result<Arc<Block>> {
        let read = || read_data_block(self.file.as_ref(), self.file_number, self.data_end, handle);
        let Some(cache) = &self.cache else {
            return read();
        };
        let key = CacheKey {
            file_number: self.file_number,
            block_offset: handle.offset,
        };
        if let Some(block) = cache.get(key) {
            return Ok(block);
        }
        let block = read()?;
        if fill_cache {
            cache.insert(key, Arc::clone(&block), block.size());
        }
        Ok(block)
    }

    /// Returns the first entry with internal key >= `target`, if any. The
    /// caller decides whether its user key matches.
    pub fn seek_entry(&self, target: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        self.seek_entry_with(target, |k, v| (k.to_vec(), v.to_vec()))
    }

    /// Like [`Table::seek_entry`], but lends the key and value to `f` instead
    /// of copying them, so a point lookup copies only what it returns.
    #[doc(hidden)]
    pub fn seek_entry_with<R>(
        &self,
        target: &[u8],
        f: impl FnOnce(&[u8], &[u8]) -> R,
    ) -> Result<Option<R>> {
        let mut index = BlockIter::new(Arc::clone(&self.index));
        index.seek(target);
        // The first block whose last key is >= target holds the answer.
        if !index.valid() {
            index.status()?;
            return Ok(None);
        }
        let handle = decode_handle(index.value(), self.file_number)?;
        let mut data = BlockIter::new(self.read_block(handle)?);
        data.seek(target);
        if data.valid() {
            return Ok(Some(f(data.key(), data.value())));
        }
        data.status()?;
        Ok(None)
    }

    /// Splits the data into at most about `max` runs of whole blocks of
    /// similar size, from the index alone. Each is given as its last internal
    /// key and its stored bytes, in key order.
    pub fn key_anchors(&self, max: usize) -> Result<Vec<(Vec<u8>, u64)>> {
        let run = (self.data_end / max.max(1) as u64).max(1);
        let mut index = BlockIter::new(Arc::clone(&self.index));
        index.seek_to_first();
        let (mut anchors, mut bytes, mut last_key) = (Vec::new(), 0u64, Vec::new());
        while index.valid() {
            let handle = decode_handle(index.value(), self.file_number)?;
            bytes = bytes.saturating_add(handle.size);
            last_key.clear();
            last_key.extend_from_slice(index.key());
            if bytes >= run {
                anchors.push((last_key.clone(), bytes));
                bytes = 0;
            }
            index.next();
        }
        index.status()?;
        if bytes > 0 {
            anchors.push((last_key, bytes));
        }
        Ok(anchors)
    }

    /// A two-level iterator over every entry.
    pub fn iter(self: &Arc<Self>) -> TableIter {
        self.iter_with(true)
    }

    /// Like [`Table::iter`] but adding nothing to the block cache, for bulk
    /// reads such as compaction that would push out hot blocks.
    pub fn iter_without_filling_cache(self: &Arc<Self>) -> TableIter {
        self.iter_with(false)
    }

    fn iter_with(self: &Arc<Self>, fill_cache: bool) -> TableIter {
        TableIter {
            fill_cache,
            index: BlockIter::new(Arc::clone(&self.index)),
            table: Arc::clone(self),
            data: None,
            err: None,
        }
    }
}

/// Loads the bloom filter named by the metaindex block, if it names one.
fn read_filter(
    file: &dyn RandomAccessFile,
    file_number: u64,
    data_end: u64,
    metaindex: BlockHandle,
) -> Result<Option<Filter>> {
    // Names are plain strings, not internal keys, so walk rather than seek.
    let mut it = BlockIter::new(read_block(file, file_number, data_end, metaindex)?);
    it.seek_to_first();
    while it.valid() {
        if it.key() == FILTER_NAME {
            let handle = decode_handle(it.value(), file_number)?;
            let contents = read_raw_contents(file, file_number, data_end, handle)?;
            return Filter::new(contents).map(Some);
        }
        it.next();
    }
    it.status()?;
    Ok(None)
}

/// Reads, verifies and if necessary decompresses one data block.
fn read_data_block(
    file: &dyn RandomAccessFile,
    file_number: u64,
    data_end: u64,
    handle: BlockHandle,
) -> Result<Arc<Block>> {
    let (stored, ty) = read_contents(file, file_number, data_end, handle)?;
    let contents = match ty {
        CompressionType::None => stored,
        CompressionType::Lz4 => compression::decompress(&stored)
            .map_err(|what| Error::corruption(format!("table {file_number}: {what}")))?,
    };
    Ok(Arc::new(Block::new(contents)?))
}

/// Reads and verifies one block that is never compressed (index, metaindex).
fn read_block(
    file: &dyn RandomAccessFile,
    file_number: u64,
    data_end: u64,
    handle: BlockHandle,
) -> Result<Arc<Block>> {
    let contents = read_raw_contents(file, file_number, data_end, handle)?;
    Ok(Arc::new(Block::new(contents)?))
}

/// Reads the contents of a block that must not be compressed.
fn read_raw_contents(
    file: &dyn RandomAccessFile,
    file_number: u64,
    data_end: u64,
    handle: BlockHandle,
) -> Result<Vec<u8>> {
    match read_contents(file, file_number, data_end, handle)? {
        (contents, CompressionType::None) => Ok(contents),
        _ => Err(Error::corruption(format!(
            "table {file_number}: compressed index or meta block"
        ))),
    }
}

/// Reads a block as stored, verifying its trailer and bounds.
fn read_contents(
    file: &dyn RandomAccessFile,
    file_number: u64,
    data_end: u64,
    handle: BlockHandle,
) -> Result<(Vec<u8>, CompressionType)> {
    let corrupt = |what: &str| Error::corruption(format!("table {file_number}: {what}"));
    let len = usize::try_from(handle.size)
        .ok()
        .and_then(|n| n.checked_add(BLOCK_TRAILER_SIZE))
        .ok_or_else(|| corrupt("block handle too large"))?;
    let end = handle.offset.checked_add(len as u64);
    if end.is_none_or(|e| e > data_end) {
        return Err(corrupt("block handle out of range"));
    }
    let mut buf = vec![0u8; len];
    file.read_exact_at(&mut buf, handle.offset)?;
    let contents_len = len - BLOCK_TRAILER_SIZE;
    let ty = buf[contents_len];
    let stored = u32::from_le_bytes(buf[contents_len + 1..].try_into().expect("4 bytes"));
    let actual = checksum::extend(checksum::crc32c(&buf[..contents_len]), &[ty]);
    if checksum::unmask(stored) != actual {
        return Err(corrupt("block checksum mismatch"));
    }
    let ty = CompressionType::try_from(ty).map_err(|_| corrupt("unknown compression type"))?;
    buf.truncate(contents_len);
    Ok((buf, ty))
}

fn decode_handle(src: &[u8], file_number: u64) -> Result<BlockHandle> {
    BlockHandle::decode_from(src)
        .map(|(h, _)| h)
        .ok_or_else(|| Error::corruption(format!("table {file_number}: bad index entry")))
}

/// Iterates a table by walking the index block and loading data blocks.
#[derive(Debug)]
pub struct TableIter {
    table: Arc<Table>,
    index: BlockIter,
    data: Option<BlockIter>,
    err: Option<Error>,
    fill_cache: bool,
}

impl TableIter {
    /// Loads the data block the index iterator points at.
    fn load_data_block(&mut self) {
        self.data = None;
        if !self.index.valid() {
            return;
        }
        let block = decode_handle(self.index.value(), self.table.file_number)
            .and_then(|h| self.table.block(h, self.fill_cache));
        match block {
            Ok(b) => self.data = Some(BlockIter::new(b)),
            Err(e) => self.err = Some(e),
        }
    }

    /// Moves forward past exhausted (or empty) data blocks.
    fn skip_exhausted_blocks(&mut self) {
        loop {
            if self.err.is_some() {
                self.data = None;
                return;
            }
            match &self.data {
                Some(d) if d.valid() => return,
                Some(d) => {
                    if let Err(e) = d.status() {
                        self.err = Some(e);
                        continue;
                    }
                }
                None => {}
            }
            if !self.index.valid() {
                if let Err(e) = self.index.status() {
                    self.err = Some(e);
                }
                self.data = None;
                return;
            }
            self.index.next();
            self.load_data_block();
            if let Some(d) = &mut self.data {
                d.seek_to_first();
            }
        }
    }
}

impl InternalIterator for TableIter {
    fn valid(&self) -> bool {
        self.err.is_none() && self.data.as_ref().is_some_and(|d| d.valid())
    }

    fn seek_to_first(&mut self) {
        self.err = None;
        self.index.seek_to_first();
        self.load_data_block();
        if let Some(d) = &mut self.data {
            d.seek_to_first();
        }
        self.skip_exhausted_blocks();
    }

    fn seek(&mut self, target: &[u8]) {
        self.err = None;
        self.index.seek(target);
        self.load_data_block();
        if let Some(d) = &mut self.data {
            d.seek(target);
        }
        self.skip_exhausted_blocks();
    }

    fn next(&mut self) {
        if let Some(d) = &mut self.data {
            d.next();
        }
        self.skip_exhausted_blocks();
    }

    fn key(&self) -> &[u8] {
        self.data
            .as_ref()
            .expect("key() on an invalid iterator")
            .key()
    }

    fn value(&self) -> &[u8] {
        self.data
            .as_ref()
            .expect("value() on an invalid iterator")
            .value()
    }

    fn status(&self) -> Result<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        self.index.status()
    }
}
