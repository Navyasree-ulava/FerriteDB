//! Atomic groups of writes.

/// One operation in a [`WriteBatch`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum BatchOp {
    /// Set `key` to `value`.
    Put {
        /// The key.
        key: Vec<u8>,
        /// The value.
        value: Vec<u8>,
    },
    /// Remove `key`.
    Delete {
        /// The key.
        key: Vec<u8>,
    },
}

/// A group of writes applied atomically: after a crash, either all of them
/// are visible or none are.
///
/// Within a batch, later operations on the same key win. Each batch is
/// written to the WAL as one record and gets a contiguous range of sequence
/// numbers. The binary encoding is defined in Phase 1 together with the WAL.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct WriteBatch {
    ops: Vec<BatchOp>,
    approximate_bytes: usize,
}

impl WriteBatch {
    /// Creates an empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Queues a put.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        let (key, value) = (key.into(), value.into());
        self.approximate_bytes += key.len() + value.len();
        self.ops.push(BatchOp::Put { key, value });
        self
    }

    /// Queues a delete.
    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        let key = key.into();
        self.approximate_bytes += key.len();
        self.ops.push(BatchOp::Delete { key });
        self
    }

    /// Number of queued operations.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Whether the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Sum of key and value lengths, used for memtable accounting.
    pub fn approximate_bytes(&self) -> usize {
        self.approximate_bytes
    }

    /// The queued operations in order.
    pub fn ops(&self) -> &[BatchOp] {
        &self.ops
    }

    /// Removes all operations, keeping the allocation for reuse.
    pub fn clear(&mut self) {
        self.ops.clear();
        self.approximate_bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_and_clears() {
        let mut b = WriteBatch::new();
        assert!(b.is_empty());
        b.put("k1", "v1").delete("k2").put(b"k3".to_vec(), vec![0u8; 10]);
        assert_eq!(b.len(), 3);
        assert_eq!(b.approximate_bytes(), 2 + 2 + 2 + 2 + 10);
        assert_eq!(b.ops()[1], BatchOp::Delete { key: b"k2".to_vec() });
        b.clear();
        assert!(b.is_empty());
        assert_eq!(b.approximate_bytes(), 0);
    }
}
