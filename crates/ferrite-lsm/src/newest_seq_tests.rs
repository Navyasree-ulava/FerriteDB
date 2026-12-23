//! `DbInner::newest_seq`, against SuperVersions assembled by hand so that
//! each version of a key sits in a chosen memtable or table file.

use super::*;
use ferrite_core::fs::MemFs;

use crate::version_set::Version;
use ValueKind::{Delete, Put};

type Entries<'a> = &'a [(&'a str, u64, ValueKind)];

struct Fixture {
    db: Db,
    fs: Arc<MemFs>,
    opts: Options,
    sv: SuperVersion,
    next_file: u64,
}

impl Fixture {
    fn new(bloom_bits_per_key: u32) -> Fixture {
        let fs = Arc::new(MemFs::new());
        let opts = Options {
            bloom_bits_per_key,
            ..Options::default()
        };
        let db = Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, "/db", opts.clone()).unwrap();
        Fixture {
            db,
            fs,
            opts,
            sv: SuperVersion {
                mem: Arc::default(),
                imms: Vec::new(),
                version: Arc::default(),
            },
            next_file: 1000,
        }
    }

    fn memtable(entries: Entries<'_>) -> Arc<MemTable> {
        let mem = MemTable::new();
        for &(key, seq, kind) in entries {
            mem.add(SeqNo::new(seq).unwrap(), kind, key.as_bytes(), b"");
        }
        Arc::new(mem)
    }

    fn mem(&mut self, entries: Entries<'_>) {
        self.sv.mem = Self::memtable(entries);
    }

    /// Adds an immutable memtable older than those already added.
    fn imm(&mut self, entries: Entries<'_>) {
        self.sv.imms.push(Self::memtable(entries));
    }

    /// Adds a table file. L0 files must be added oldest first, and the files
    /// of a deeper level in key order.
    fn table(&mut self, level: usize, entries: Entries<'_>) {
        let mem = Self::memtable(entries);
        let meta = write_level0_table(
            self.fs.as_ref(),
            Path::new("/db"),
            &self.opts,
            &mem,
            self.next_file,
            None,
        )
        .unwrap()
        .table;
        self.next_file += 1;
        let mut version = Version::clone(&self.sv.version);
        version.files[level].push(Arc::new(meta));
        self.sv.version = Arc::new(version);
    }

    fn newest(&self, key: &str) -> Option<u64> {
        let seq = self.db.inner.newest_seq(&self.sv, key.as_bytes()).unwrap();
        seq.map(SeqNo::get)
    }
}

/// Puts versions of `k` in every source from `first` down (0 is the
/// memtable), each older than the one above, and checks that the newest wins.
fn check_from(first: usize, kind: ValueKind) {
    let mut f = Fixture::new(10);
    let at = |source: usize| {
        let k = if source == first { kind } else { Put };
        (source >= first).then_some(("k", 100 - 10 * source as u64, k))
    };
    let entries = |source| at(source).into_iter().collect::<Vec<_>>();
    f.mem(&entries(0));
    f.imm(&entries(1));
    f.imm(&entries(2));
    // L0 is stored oldest first; the newest L0 file does not have the key.
    for source in [4, 3] {
        if let Some(e) = at(source) {
            f.table(0, &[e]);
        }
    }
    f.table(0, &[("a", 1, Put), ("z", 2, Put)]);
    for (source, level) in [(5, 1), (6, 3)] {
        if let Some(e) = at(source) {
            f.table(level, &[e]);
        }
    }
    assert_eq!(f.newest("k"), Some(100 - 10 * first as u64));
}

#[test]
fn newest_in_the_memtable() {
    check_from(0, Put);
}

#[test]
fn newest_in_an_immutable_memtable() {
    check_from(1, Put);
    check_from(2, Put);
}

#[test]
fn newest_in_level0() {
    check_from(3, Put);
    check_from(4, Put);
}

#[test]
fn newest_in_a_deeper_level() {
    check_from(5, Put);
    check_from(6, Put);
}

#[test]
fn a_tombstone_counts_as_the_newest_version() {
    for source in 0..=6 {
        check_from(source, Delete);
    }
}

#[test]
fn only_the_candidate_file_of_a_level_is_used() {
    let mut f = Fixture::new(10);
    f.table(1, &[("a", 5, Put), ("c", 6, Put)]);
    f.table(1, &[("j", 7, Put), ("k", 8, Delete)]);
    f.table(1, &[("x", 9, Put)]);
    assert_eq!(f.newest("k"), Some(8));
    assert_eq!(f.newest("a"), Some(5));
    assert_eq!(f.newest("x"), Some(9));
}

#[test]
fn an_absent_key() {
    let mut f = Fixture::new(10);
    assert_eq!(f.newest("k"), None);
    f.mem(&[("b", 40, Put)]);
    f.imm(&[("c", 30, Put)]);
    f.table(0, &[("a", 20, Put), ("z", 21, Put)]);
    f.table(2, &[("a", 10, Put), ("z", 11, Put)]);
    assert_eq!(f.newest("k"), None);
    assert_eq!(f.newest("zz"), None);
}

#[test]
fn a_key_that_is_a_prefix_of_another() {
    // Without filters the table seeks really land on the other key.
    for bloom_bits in [0, 10] {
        let mut f = Fixture::new(bloom_bits);
        f.mem(&[("ab", 50, Put)]);
        f.imm(&[("ab", 40, Delete)]);
        f.table(0, &[("0", 29, Put), ("ab", 30, Put)]);
        f.table(1, &[("0", 19, Put), ("ab", 20, Put)]);
        assert_eq!(f.newest("a"), None);
        assert_eq!(f.newest("abc"), None);
        f.table(2, &[("a", 10, Put), ("ab", 11, Put)]);
        assert_eq!(f.newest("a"), Some(10));
        assert_eq!(f.newest("ab"), Some(50));
    }
}
