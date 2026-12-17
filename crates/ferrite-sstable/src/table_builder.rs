//! Writes an SSTable from sorted entries.

use ferrite_core::fs::WritableFile;
use ferrite_core::key::{TRAILER_LEN, compare_internal_keys};
use ferrite_core::{Result, checksum};

use crate::block_builder::BlockBuilder;
use crate::bloom;
use crate::compression;
use crate::footer::Footer;
use crate::{
    BlockHandle, CompressionType, DEFAULT_BLOCK_SIZE, DEFAULT_BLOOM_BITS_PER_KEY,
    DEFAULT_RESTART_INTERVAL, FILTER_NAME,
};

/// Tuning knobs for table construction.
#[derive(Clone, Copy, Debug)]
pub struct TableOptions {
    /// Target uncompressed data block size.
    pub block_size: usize,
    /// Entries between restart points in data blocks.
    pub restart_interval: usize,
    /// Bloom filter bits per user key; 0 writes no filter.
    pub bloom_bits_per_key: u32,
    /// Compression for data blocks. A block that does not shrink by at least
    /// 12.5% is stored raw.
    pub compression: CompressionType,
}

impl Default for TableOptions {
    fn default() -> Self {
        TableOptions {
            block_size: DEFAULT_BLOCK_SIZE,
            restart_interval: DEFAULT_RESTART_INTERVAL,
            bloom_bits_per_key: DEFAULT_BLOOM_BITS_PER_KEY,
            compression: CompressionType::None,
        }
    }
}

/// Summary of a finished table, recorded in the manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableProperties {
    /// Number of entries.
    pub num_entries: u64,
    /// Total file size in bytes.
    pub file_size: u64,
    /// Smallest internal key (empty if the table has no entries).
    pub smallest: Vec<u8>,
    /// Largest internal key (empty if the table has no entries).
    pub largest: Vec<u8>,
}

/// Streams sorted entries into a new table file.
#[derive(Debug)]
pub struct TableBuilder {
    file: Box<dyn WritableFile>,
    opts: TableOptions,
    offset: u64,
    data_block: BlockBuilder,
    index_block: BlockBuilder,
    num_entries: u64,
    smallest: Vec<u8>,
    largest: Vec<u8>,
    /// Hashes of the distinct user keys, for the bloom filter.
    key_hashes: Vec<u64>,
}

impl TableBuilder {
    /// Starts a table in a newly created, empty file.
    pub fn new(file: Box<dyn WritableFile>, opts: TableOptions) -> Self {
        TableBuilder {
            file,
            opts,
            offset: 0,
            data_block: BlockBuilder::new(opts.restart_interval),
            index_block: BlockBuilder::new(1),
            num_entries: 0,
            smallest: Vec::new(),
            largest: Vec::new(),
            key_hashes: Vec::new(),
        }
    }

    /// Adds an entry. Keys (encoded internal keys) must be strictly increasing.
    pub fn add(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        debug_assert!(
            self.num_entries == 0 || compare_internal_keys(&self.largest, key).is_lt(),
            "keys must be added in increasing order"
        );
        if self.num_entries == 0 {
            self.smallest = key.to_vec();
        }
        if self.opts.bloom_bits_per_key > 0 {
            let user_key = &key[..key.len().saturating_sub(TRAILER_LEN)];
            let hash = bloom::hash(user_key);
            // Versions of one key are adjacent; count it once.
            if self.key_hashes.last() != Some(&hash) {
                self.key_hashes.push(hash);
            }
        }
        self.largest.clear();
        self.largest.extend_from_slice(key);
        self.num_entries += 1;
        self.data_block.add(key, value);
        if self.data_block.size_estimate() >= self.opts.block_size {
            self.flush_data_block()?;
        }
        Ok(())
    }

    /// Number of entries added so far.
    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }

    /// Bytes written so far plus the pending block.
    pub fn estimated_size(&self) -> u64 {
        self.offset + self.data_block.size_estimate() as u64
    }

    fn flush_data_block(&mut self) -> Result<()> {
        if self.data_block.is_empty() {
            return Ok(());
        }
        // Index key: the block's last key. (A shorter separator would make
        // the index smaller; that is a Phase 5 optimization.)
        let last_key = self.data_block.last_key().to_vec();
        let contents = self.data_block.finish();
        let compressed = match self.opts.compression {
            CompressionType::None => None,
            CompressionType::Lz4 => compression::compress(&contents),
        };
        let handle = match &compressed {
            Some(stored) => self.write_block_as(stored, CompressionType::Lz4)?,
            None => self.write_block(&contents)?,
        };
        let mut encoded = Vec::with_capacity(BlockHandle::MAX_ENCODED_LEN);
        handle.encode_to(&mut encoded);
        self.index_block.add(&last_key, &encoded);
        Ok(())
    }

    /// Writes an uncompressed block plus trailer, returning the block's handle.
    fn write_block(&mut self, contents: &[u8]) -> Result<BlockHandle> {
        self.write_block_as(contents, CompressionType::None)
    }

    /// Writes `contents`, already encoded as `ty`, plus trailer.
    fn write_block_as(&mut self, contents: &[u8], ty: CompressionType) -> Result<BlockHandle> {
        let handle = BlockHandle {
            offset: self.offset,
            size: contents.len() as u64,
        };
        let ty = ty as u8;
        let crc = checksum::mask(checksum::extend(checksum::crc32c(contents), &[ty]));
        let mut trailer = [0u8; crate::BLOCK_TRAILER_SIZE];
        trailer[0] = ty;
        trailer[1..].copy_from_slice(&crc.to_le_bytes());
        self.file.append(contents)?;
        self.file.append(&trailer)?;
        self.offset += (contents.len() + trailer.len()) as u64;
        Ok(handle)
    }

    /// Writes the remaining blocks and footer and syncs the file. The table
    /// is durable when this returns (its directory entry still needs
    /// `sync_dir`).
    pub fn finish(mut self) -> Result<TableProperties> {
        self.flush_data_block()?;
        let mut metaindex = BlockBuilder::new(1);
        if !self.key_hashes.is_empty() {
            let filter = bloom::build(&self.key_hashes, self.opts.bloom_bits_per_key);
            let mut encoded = Vec::with_capacity(BlockHandle::MAX_ENCODED_LEN);
            self.write_block(&filter)?.encode_to(&mut encoded);
            metaindex.add(FILTER_NAME, &encoded);
        }
        let metaindex = metaindex.finish();
        let metaindex = self.write_block(&metaindex)?;
        let index_contents = self.index_block.finish();
        let index = self.write_block(&index_contents)?;
        let footer = Footer { metaindex, index }.encode();
        self.file.append(&footer)?;
        self.offset += footer.len() as u64;
        self.file.sync()?;
        Ok(TableProperties {
            num_entries: self.num_entries,
            file_size: self.offset,
            smallest: self.smallest,
            largest: self.largest,
        })
    }
}
