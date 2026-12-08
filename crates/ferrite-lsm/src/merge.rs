//! K-way merge of sorted internal iterators.

use std::cmp::Ordering;

use ferrite_core::Result;
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::compare_internal_keys;

/// A boxed child iterator that can move between threads.
pub type BoxedIter = Box<dyn InternalIterator + Send>;

/// Merges children into one sorted stream using a binary min-heap of child
/// indices. Internal keys are unique across children (sequence numbers are
/// unique), so there are no ties to break.
pub struct MergingIterator {
    children: Vec<BoxedIter>,
    /// Indices of valid children, heap-ordered by current key.
    heap: Vec<usize>,
}

impl std::fmt::Debug for MergingIterator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergingIterator")
            .field("children", &self.children.len())
            .finish()
    }
}

impl MergingIterator {
    /// Creates an unpositioned merge over `children`.
    pub fn new(children: Vec<BoxedIter>) -> Self {
        MergingIterator {
            children,
            heap: Vec::new(),
        }
    }

    fn less(&self, a: usize, b: usize) -> bool {
        compare_internal_keys(self.children[a].key(), self.children[b].key()) == Ordering::Less
    }

    fn sift_down(&mut self, mut i: usize) {
        loop {
            let (l, r) = (2 * i + 1, 2 * i + 2);
            let mut smallest = i;
            if l < self.heap.len() && self.less(self.heap[l], self.heap[smallest]) {
                smallest = l;
            }
            if r < self.heap.len() && self.less(self.heap[r], self.heap[smallest]) {
                smallest = r;
            }
            if smallest == i {
                return;
            }
            self.heap.swap(i, smallest);
            i = smallest;
        }
    }

    fn rebuild(&mut self) {
        self.heap = (0..self.children.len())
            .filter(|&i| self.children[i].valid())
            .collect();
        for i in (0..self.heap.len() / 2).rev() {
            self.sift_down(i);
        }
    }
}

impl InternalIterator for MergingIterator {
    fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    fn seek_to_first(&mut self) {
        for c in &mut self.children {
            c.seek_to_first();
        }
        self.rebuild();
    }

    fn seek(&mut self, target: &[u8]) {
        for c in &mut self.children {
            c.seek(target);
        }
        self.rebuild();
    }

    fn next(&mut self) {
        let top = self.heap[0];
        self.children[top].next();
        if !self.children[top].valid() {
            let last = self.heap.pop().expect("valid() checked by caller");
            if self.heap.is_empty() {
                return;
            }
            self.heap[0] = last;
        }
        self.sift_down(0);
    }

    fn key(&self) -> &[u8] {
        self.children[self.heap[0]].key()
    }

    fn value(&self) -> &[u8] {
        self.children[self.heap[0]].value()
    }

    fn status(&self) -> Result<()> {
        self.children.iter().try_for_each(|c| c.status())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrite_core::iter::{VecIter, collect_remaining};
    use ferrite_core::{InternalKey, SeqNo, ValueKind};

    fn ik(k: &str, s: u64) -> Vec<u8> {
        InternalKey::new(k.as_bytes(), SeqNo::new(s).unwrap(), ValueKind::Put)
            .as_bytes()
            .to_vec()
    }

    #[test]
    fn merges_in_internal_key_order() {
        let a = VecIter::new(vec![
            (ik("a", 1), b"a1".to_vec()),
            (ik("c", 3), b"c3".to_vec()),
        ]);
        let b = VecIter::new(vec![
            (ik("a", 2), b"a2".to_vec()),
            (ik("b", 1), b"b1".to_vec()),
        ]);
        let empty = VecIter::new(vec![]);
        let mut m = MergingIterator::new(vec![Box::new(a), Box::new(empty), Box::new(b)]);
        m.seek_to_first();
        let vals: Vec<Vec<u8>> = collect_remaining(&mut m)
            .unwrap()
            .into_iter()
            .map(|e| e.1)
            .collect();
        assert_eq!(
            vals,
            vec![
                b"a2".to_vec(),
                b"a1".to_vec(),
                b"b1".to_vec(),
                b"c3".to_vec()
            ]
        );

        m.seek(&ik("b", 5));
        assert_eq!(m.value(), b"b1");
    }
}
