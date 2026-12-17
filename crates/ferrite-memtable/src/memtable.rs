//! The memtable: versioned entries for the newest writes.

use std::sync::Arc;

use ferrite_core::iter::InternalIterator;
use ferrite_core::key::{ParsedInternalKey, TRAILER_LEN, encode_internal_key, pack_trailer};
use ferrite_core::{Result, SeqNo, ValueKind};

use crate::skiplist::{Position, SkipList};

/// Outcome of a point lookup in a memtable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup {
    /// The newest visible version is a value.
    Found(Vec<u8>),
    /// The newest visible version is a tombstone: stop searching older data.
    Deleted,
    /// No visible version here: keep searching older data.
    NotFound,
}

/// Write buffer holding the newest entries, keyed by internal key.
#[derive(Debug, Default)]
pub struct MemTable {
    list: SkipList,
}

impl MemTable {
    /// Creates an empty memtable.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds an entry. `seq` must be unique across the memtable's lifetime.
    pub fn add(&self, seq: SeqNo, kind: ValueKind, user_key: &[u8], value: &[u8]) {
        debug_assert_ne!(
            kind,
            ValueKind::BlobIndex,
            "memtables hold no value pointers"
        );
        let trailer = pack_trailer(seq, kind).to_le_bytes();
        self.list.insert(user_key, &trailer, value);
    }

    /// Looks up the newest version of `user_key` visible at `snapshot`.
    pub fn get(&self, user_key: &[u8], snapshot: SeqNo) -> Lookup {
        let mut target = Vec::with_capacity(user_key.len() + TRAILER_LEN);
        encode_internal_key(&mut target, user_key, snapshot, ValueKind::SEEK);
        let mut cursor = self.list.cursor();
        cursor.seek(&target);
        if !cursor.valid() {
            return Lookup::NotFound;
        }
        match ParsedInternalKey::parse(cursor.key()) {
            Some(p) if p.user_key == user_key => match p.kind {
                ValueKind::Put => Lookup::Found(cursor.value().to_vec()),
                ValueKind::Delete => Lookup::Deleted,
                ValueKind::BlobIndex => unreachable!("memtables hold no value pointers"),
            },
            _ => Lookup::NotFound,
        }
    }

    /// Returns the sequence number and kind of the newest version of
    /// `user_key`, whatever its sequence number, or `None` if the memtable
    /// holds no version of it.
    pub fn latest(&self, user_key: &[u8]) -> Option<(SeqNo, ValueKind)> {
        let mut target = Vec::with_capacity(user_key.len() + TRAILER_LEN);
        encode_internal_key(&mut target, user_key, SeqNo::MAX, ValueKind::SEEK);
        let mut cursor = self.list.cursor();
        cursor.seek(&target);
        if !cursor.valid() {
            return None;
        }
        let p = ParsedInternalKey::parse(cursor.key())?;
        (p.user_key == user_key).then_some((p.seqno, p.kind))
    }

    /// Number of entries (every version counts).
    pub fn len(&self) -> usize {
        self.list.len()
    }

    /// Whether the memtable has no entries.
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// Memory reserved for entries, used to decide when to flush.
    pub fn approximate_memory_usage(&self) -> usize {
        self.list.memory_usage()
    }

    /// An iterator that keeps the memtable alive while it is in use.
    pub fn iter(self: &Arc<Self>) -> MemTableIter {
        MemTableIter {
            table: Arc::clone(self),
            pos: Position::END,
        }
    }
}

/// Owning iterator over a memtable's entries in internal key order.
#[derive(Debug)]
pub struct MemTableIter {
    table: Arc<MemTable>,
    /// Always END or a position produced by `table.list`.
    pos: Position,
}

// SAFETY: `pos` points into the skiplist owned by `table`, which the Arc keeps
// alive; published nodes are immutable, and the skiplist is Sync.
unsafe impl Send for MemTableIter {}

impl InternalIterator for MemTableIter {
    fn valid(&self) -> bool {
        self.pos.is_valid()
    }

    fn seek_to_first(&mut self) {
        self.pos = self.table.list.first();
    }

    fn seek(&mut self, target: &[u8]) {
        self.pos = self.table.list.seek(target);
    }

    fn next(&mut self) {
        // SAFETY: `pos` invariant (see field docs).
        self.pos = unsafe { self.table.list.next(self.pos) };
    }

    fn key(&self) -> &[u8] {
        // SAFETY: `pos` invariant (see field docs).
        unsafe { self.table.list.entry(self.pos).0 }
    }

    fn value(&self) -> &[u8] {
        // SAFETY: `pos` invariant (see field docs).
        unsafe { self.table.list.entry(self.pos).1 }
    }

    fn status(&self) -> Result<()> {
        Ok(())
    }
}
