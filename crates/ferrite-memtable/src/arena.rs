//! Bump allocator backing the skiplist.

use std::ptr::NonNull;

/// Size of a regular chunk.
const CHUNK_BYTES: usize = 1 << 20;
/// Requests larger than this get a dedicated chunk so they do not waste
/// the tail of a regular one.
const LARGE_THRESHOLD: usize = CHUNK_BYTES / 4;

/// Hands out 8-byte-aligned, zero-initialized memory that stays valid and
/// never moves until the arena is dropped. There is no per-allocation free.
#[derive(Debug)]
pub(crate) struct Arena {
    /// Every chunk, owned through a raw pointer obtained once from
    /// `Box::into_raw`, so no later borrow of the box invalidates pointers
    /// already handed out.
    chunks: Vec<NonNull<[u64]>>,
    /// Next free word in the current regular chunk, and words left in it.
    cursor: Option<NonNull<u64>>,
    remaining_words: usize,
    allocated_bytes: usize,
    used_bytes: usize,
}

// SAFETY: the arena exclusively owns its chunks (plain heap memory with no
// thread affinity); the raw pointers are only an ownership representation.
unsafe impl Send for Arena {}

impl Arena {
    pub(crate) fn new() -> Self {
        Arena {
            chunks: Vec::new(),
            cursor: None,
            remaining_words: 0,
            allocated_bytes: 0,
            used_bytes: 0,
        }
    }

    /// Bytes handed out by `alloc` (rounded to 8). This, not the reserved
    /// chunk space, is what flush decisions use, so small write buffers work.
    pub(crate) fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    /// Total bytes reserved from the system, including unused chunk tails.
    #[allow(dead_code)] // used by tests; kept for diagnostics
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.allocated_bytes
    }

    fn new_chunk(&mut self, words: usize) -> NonNull<u64> {
        let boxed: Box<[u64]> = vec![0u64; words].into_boxed_slice();
        // SAFETY: Box::into_raw never returns null.
        let raw = unsafe { NonNull::new_unchecked(Box::into_raw(boxed)) };
        self.chunks.push(raw);
        self.allocated_bytes += words * 8;
        raw.cast::<u64>()
    }

    /// Allocates `bytes` bytes, rounded up to a multiple of 8, aligned to 8.
    pub(crate) fn alloc(&mut self, bytes: usize) -> NonNull<u8> {
        let words = bytes.div_ceil(8).max(1);
        self.used_bytes += words * 8;
        if words * 8 > LARGE_THRESHOLD {
            return self.new_chunk(words).cast();
        }
        if words > self.remaining_words || self.cursor.is_none() {
            let total = CHUNK_BYTES / 8;
            self.cursor = Some(self.new_chunk(total));
            self.remaining_words = total;
        }
        let ptr = self.cursor.expect("cursor set above");
        // SAFETY: `words <= remaining_words`, so the advanced pointer stays
        // within (or one past the end of) the current chunk.
        self.cursor = Some(unsafe { ptr.add(words) });
        self.remaining_words -= words;
        ptr.cast()
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        for chunk in self.chunks.drain(..) {
            // SAFETY: each pointer came from Box::into_raw in `new_chunk` and
            // is freed exactly once here. Callers guarantee no outstanding
            // references (the skiplist owns the arena and is being dropped).
            drop(unsafe { Box::from_raw(chunk.as_ptr()) });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocations_are_aligned_distinct_and_writable() {
        let mut arena = Arena::new();
        let mut ptrs = Vec::new();
        for size in [1usize, 7, 8, 9, 100, 4096, LARGE_THRESHOLD + 1, 3] {
            let p = arena.alloc(size);
            assert_eq!(p.as_ptr() as usize % 8, 0);
            // SAFETY: the arena just handed out `size` writable bytes.
            unsafe { std::ptr::write_bytes(p.as_ptr(), 0xab, size) };
            ptrs.push((p, size));
        }
        for (p, size) in &ptrs {
            // SAFETY: memory stays valid until the arena drops.
            let bytes = unsafe { std::slice::from_raw_parts(p.as_ptr(), *size) };
            assert!(
                bytes.iter().all(|&b| b == 0xab),
                "an allocation was overwritten"
            );
        }
        assert!(arena.allocated_bytes() >= CHUNK_BYTES + LARGE_THRESHOLD);
        assert!(arena.used_bytes() < arena.allocated_bytes());
        assert!(arena.used_bytes() >= ptrs.iter().map(|(_, s)| s).sum::<usize>());
    }
}
