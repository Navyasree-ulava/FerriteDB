//! Transactions: writes buffered in memory, read back over a snapshot and
//! committed through `Db::write_checked`.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::btree_map::{self, BTreeMap};
use std::fmt;
use std::iter::Peekable;
use std::ops::{Bound, RangeBounds};

use ferrite_core::Result;

use crate::batch::WriteBatch;
use crate::db::Db;
use crate::db_iter::DbIterator;
use crate::options::Durability;
use crate::snapshot::Snapshot;

impl Db {
    /// Begins a [`Transaction`], which reads as of now.
    pub fn transaction(&self) -> Transaction<'_> {
        Transaction {
            snapshot: self.snapshot(),
            writes: BTreeMap::new(),
            read_keys: BTreeSet::new(),
        }
    }
}

/// A group of reads and writes that commits atomically, or not at all.
///
/// A transaction reads from a [`Snapshot`] taken when it began, with its own
/// uncommitted writes on top. Its writes are buffered in memory and nobody
/// else sees them until [`commit`](Self::commit) succeeds. Dropping a
/// transaction without committing it rolls it back.
///
/// # Conflicts
///
/// Commit fails with [`Error::Conflict`], writing nothing, if another write
/// to any of these keys committed after the transaction began (first
/// committer wins):
///
/// * a key this transaction puts or deletes,
/// * a key this transaction read with [`get_for_update`](Self::get_for_update),
///   whether or not the key existed.
///
/// **Keys read with plain [`get`](Self::get) or [`scan`](Self::scan) are not
/// conflict-checked.** A conflicted transaction is normally retried from the
/// beginning, in a new transaction, so that it sees the newer data:
///
/// ```
/// use std::sync::Arc;
/// use ferrite_core::fs::MemFs;
/// use ferrite_lsm::{Db, Options, Transaction};
/// # use ferrite_core::{Error, Result};
///
/// fn balance(txn: &mut Transaction<'_>, account: &str) -> Result<u64> {
///     let value = txn.get_for_update(account)?.expect("the account exists");
///     Ok(u64::from_le_bytes(value.try_into().expect("8 bytes")))
/// }
///
/// fn transfer(db: &Db, from: &str, to: &str, amount: u64) -> Result<()> {
///     loop {
///         let mut txn = db.transaction();
///         let a = balance(&mut txn, from)?;
///         let b = balance(&mut txn, to)?;
///         txn.put(from, (a - amount).to_le_bytes());
///         txn.put(to, (b + amount).to_le_bytes());
///         match txn.commit() {
///             Err(Error::Conflict) => continue, // someone got there first
///             result => return result,
///         }
///     }
/// }
///
/// # fn main() -> Result<()> {
/// let db = Db::open_with_fs(Arc::new(MemFs::new()), "/bank", Options::default())?;
/// db.put("alice", 100u64.to_le_bytes())?;
/// db.put("bob", 0u64.to_le_bytes())?;
/// transfer(&db, "alice", "bob", 30)?;
/// assert_eq!(db.get("alice")?, Some(70u64.to_le_bytes().to_vec()));
/// assert_eq!(db.get("bob")?, Some(30u64.to_le_bytes().to_vec()));
/// # Ok(())
/// # }
/// ```
///
/// # Isolation and write skew
///
/// This is snapshot isolation, which is weaker than serializability: it
/// allows *write skew*. Say the rule is that at least one of two doctors
/// stays on call. Alice's transaction reads that Bob is on call and takes
/// Alice off; at the same time Bob's reads that Alice is on call and takes
/// Bob off. Each was correct against its snapshot, and they wrote different
/// keys, so with plain `get` both commit and nobody is on call.
///
/// Reading the keys a decision depends on with `get_for_update` prevents it:
/// the second transaction to commit has read a key the first one wrote, so
/// it conflicts.
///
/// ```
/// use std::sync::Arc;
/// use ferrite_core::fs::MemFs;
/// use ferrite_lsm::{Db, Options};
///
/// # fn main() -> ferrite_core::Result<()> {
/// let db = Db::open_with_fs(Arc::new(MemFs::new()), "/ward", Options::default())?;
/// db.put("alice", "on call")?;
/// db.put("bob", "on call")?;
///
/// // With plain reads, both commit.
/// let mut alice = db.transaction();
/// let mut bob = db.transaction();
/// if alice.get("bob")?.as_deref() == Some(b"on call") {
///     alice.put("alice", "off");
/// }
/// if bob.get("alice")?.as_deref() == Some(b"on call") {
///     bob.put("bob", "off");
/// }
/// alice.commit()?;
/// bob.commit()?;
/// assert_eq!(db.get("alice")?.as_deref(), Some(&b"off"[..]));
/// assert_eq!(db.get("bob")?.as_deref(), Some(&b"off"[..]));
///
/// // With `get_for_update`, the second one conflicts.
/// db.put("alice", "on call")?;
/// db.put("bob", "on call")?;
/// let mut alice = db.transaction();
/// let mut bob = db.transaction();
/// if alice.get_for_update("bob")?.as_deref() == Some(b"on call") {
///     alice.put("alice", "off");
/// }
/// if bob.get_for_update("alice")?.as_deref() == Some(b"on call") {
///     bob.put("bob", "off");
/// }
/// alice.commit()?;
/// assert!(bob.commit().unwrap_err().is_conflict());
/// assert_eq!(db.get("bob")?.as_deref(), Some(&b"on call"[..]));
/// # Ok(())
/// # }
/// ```
///
/// `get_for_update` takes no lock and protects only the keys it is called
/// on. In particular it cannot protect a decision based on which keys a
/// `scan` did *not* return: another transaction may insert a new key into
/// the range (a phantom) without conflicting.
///
/// # Durability
///
/// A transaction may read data that was written with [`Durability::None`],
/// by itself or inside another transaction. Such data can vanish in a crash,
/// even if a later transaction that read it committed with
/// [`Durability::Sync`] and survives.
///
/// # Lifetime
///
/// A transaction borrows its [`Db`] and cannot outlive it:
///
/// ```compile_fail,E0597
/// use std::sync::Arc;
/// use ferrite_core::fs::MemFs;
/// use ferrite_lsm::{Db, Options};
///
/// let txn;
/// {
///     let db = Db::open_with_fs(Arc::new(MemFs::new()), "/db", Options::default()).unwrap();
///     txn = db.transaction(); // error[E0597]: `db` does not live long enough
/// }
/// txn.get("key").unwrap();
/// ```
///
/// [`Error::Conflict`]: ferrite_core::Error::Conflict
pub struct Transaction<'db> {
    snapshot: Snapshot<'db>,
    /// The newest buffered operation per key; `None` is a delete.
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// Keys read with `get_for_update`.
    read_keys: BTreeSet<Vec<u8>>,
}

impl<'db> Transaction<'db> {
    /// The snapshot the transaction reads from. It does not include the
    /// transaction's own writes.
    pub fn snapshot(&self) -> &Snapshot<'db> {
        &self.snapshot
    }

    /// Reads `key`: the transaction's own write if there is one, otherwise
    /// the value as of the snapshot. Not conflict-checked.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        match self.writes.get(key) {
            Some(value) => Ok(value.clone()),
            None => self.snapshot.get(key),
        }
    }

    /// Like [`get`](Self::get), and also makes the commit fail if anyone else
    /// writes `key` after the transaction began. This includes a key that
    /// does not exist: the commit fails if someone else creates it.
    pub fn get_for_update(&mut self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        self.read_keys.insert(key.to_vec());
        self.get(key)
    }

    /// Buffers a write of `value` to `key`.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) {
        self.writes
            .insert(key.as_ref().to_vec(), Some(value.as_ref().to_vec()));
    }

    /// Buffers a delete of `key`.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) {
        self.writes.insert(key.as_ref().to_vec(), None);
    }

    /// Iterates the keys in `range` in order, as of the snapshot with the
    /// transaction's own puts and deletes applied. Not conflict-checked.
    pub fn scan<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Result<TxnIterator<'_>> {
        let bounds = (as_slice(range.start_bound()), as_slice(range.end_bound()));
        // `BTreeMap::range` panics on an inverted range and on one that
        // excludes the same key at both ends.
        let empty = match bounds {
            (Bound::Included(s), Bound::Included(e)) => s > e,
            (Bound::Included(s) | Bound::Excluded(s), Bound::Included(e) | Bound::Excluded(e)) => {
                s >= e
            }
            _ => false,
        };
        let writes = (!empty).then(|| self.writes.range::<[u8], _>(bounds).peekable());
        Ok(TxnIterator {
            base: self.snapshot.scan::<&[u8]>(bounds)?.peekable(),
            writes,
            done: empty,
        })
    }

    /// Commits the transaction with the database's default durability
    /// ([`Options::durability`](crate::Options::durability)). See
    /// [`commit_with`](Self::commit_with).
    pub fn commit(self) -> Result<()> {
        let durability = self.snapshot.db().default_durability();
        self.commit_with(durability)
    }

    /// Applies the transaction's writes atomically with the given durability,
    /// or fails with [`Error::Conflict`](ferrite_core::Error::Conflict) and
    /// writes nothing. A transaction that only read with `get_for_update` is
    /// still validated; one with no writes and no such reads always succeeds.
    pub fn commit_with(self, durability: Durability) -> Result<()> {
        if self.writes.is_empty() && self.read_keys.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        for (key, value) in &self.writes {
            match value {
                Some(value) => batch.put(key, value),
                None => batch.delete(key),
            };
        }
        // `self.snapshot` stays registered until this returns, as the check
        // requires.
        self.snapshot
            .db()
            .write_checked(&batch, durability, &self.snapshot, self.read_keys)
    }
}

impl fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction")
            .field("sequence", &self.snapshot.sequence())
            .field("writes", &self.writes.len())
            .field("read_for_update", &self.read_keys.len())
            .finish()
    }
}

fn as_slice(bound: Bound<&impl AsRef<[u8]>>) -> Bound<&[u8]> {
    bound.map(AsRef::as_ref)
}

type WriteRange<'txn> = btree_map::Range<'txn, Vec<u8>, Option<Vec<u8>>>;

/// Iterator over `(key, value)` pairs in key order, as seen by a
/// [`Transaction`]. Returned by [`Transaction::scan`]. Stops after the first
/// error.
#[derive(Debug)]
pub struct TxnIterator<'txn> {
    base: Peekable<DbIterator>,
    /// The transaction's own writes in the range; `None` if the range is empty.
    writes: Option<Peekable<WriteRange<'txn>>>,
    done: bool,
}

impl Iterator for TxnIterator<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let writes = self.writes.as_mut()?;
        loop {
            let order = match (self.base.peek(), writes.peek()) {
                (Some(Err(_)), _) => {
                    self.done = true;
                    return self.base.next();
                }
                (Some(Ok((b, _))), Some((w, _))) => b.cmp(w),
                (Some(Ok(_)), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => {
                    self.done = true;
                    return None;
                }
            };
            match order {
                Ordering::Less => return self.base.next(),
                // The transaction's write replaces the snapshot's value.
                Ordering::Equal => {
                    self.base.next();
                }
                Ordering::Greater => {}
            }
            if let Some((key, Some(value))) = writes.next() {
                return Some(Ok((key.clone(), value.clone())));
            }
            // A delete: nothing to yield for this key.
        }
    }
}
