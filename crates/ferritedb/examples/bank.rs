//! Moves money between accounts from several threads with transactions. The
//! total stays the same, which it would not with plain `get` and `put`.
//!
//! ```sh
//! cargo run -p ferritedb --example bank
//! ```

use ferritedb::{Db, Durability, Error, Options, Result};

const ACCOUNTS: [&str; 3] = ["asha", "ravi", "meena"];

fn balance(value: Option<Vec<u8>>) -> u64 {
    value
        .and_then(|v| String::from_utf8(v).ok()?.parse().ok())
        .unwrap_or(0)
}

/// Moves one unit, trying again if another thread changed the same account.
fn transfer(db: &Db, from: &str, to: &str) -> Result<()> {
    loop {
        let mut txn = db.transaction();
        let have = balance(txn.get_for_update(from)?);
        let other = balance(txn.get_for_update(to)?);
        if have == 0 {
            return Ok(());
        }
        txn.put(from, (have - 1).to_string());
        txn.put(to, (other + 1).to_string());
        match txn.commit() {
            Err(Error::Conflict) => {}
            result => return result,
        }
    }
}

fn main() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("ferritedb-bank-{}", std::process::id()));
    let mut options = Options::default();
    // Faster, and still safe if only the program crashes. The default also
    // survives power loss.
    options.durability = Durability::Buffered;
    let db = Db::open(&dir, options)?;
    for name in ACCOUNTS {
        db.put(name, "100")?;
    }

    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..3)
            .map(|i| {
                let db = &db;
                scope.spawn(move || {
                    for _ in 0..100 {
                        transfer(db, ACCOUNTS[i], ACCOUNTS[(i + 1) % 3])?;
                    }
                    Ok::<(), Error>(())
                })
            })
            .collect();
        threads
            .into_iter()
            .try_for_each(|t| t.join().expect("a transfer thread panicked"))
    })?;

    let mut total = 0;
    for name in ACCOUNTS {
        let amount = balance(db.get(name)?);
        println!("{name} has {amount}");
        total += amount;
    }
    println!("total {total}");

    drop(db);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
