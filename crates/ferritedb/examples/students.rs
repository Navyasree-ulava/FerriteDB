//! Keeps student records: add, look up, list, change and remove.
//!
//! ```sh
//! cargo run -p ferritedb --example students
//! ```

use ferritedb::{Db, Options, Result, WriteBatch};

fn main() -> Result<()> {
    // A throwaway folder, so every run starts empty. A real program passes
    // the folder where its data should stay.
    let dir = std::env::temp_dir().join(format!("ferritedb-students-{}", std::process::id()));
    let db = Db::open(&dir, Options::default())?;

    // Keys that start the same way sort together, which works like a table.
    let mut batch = WriteBatch::new();
    batch
        .put("student:101", "Asha, CSE")
        .put("student:102", "Ravi, ECE")
        .put("student:103", "Meena, CSE");
    db.write(&batch)?;

    if let Some(record) = db.get("student:102")? {
        println!("102 is {}", String::from_utf8_lossy(&record));
    }

    db.put("student:102", "Ravi, CSE")?;
    db.delete("student:103")?;

    println!("all students");
    // ';' is the character after ':', so this range is every "student:" key.
    for item in db.scan("student:".."student;")? {
        let (key, record) = item?;
        println!(
            "  {} = {}",
            String::from_utf8_lossy(&key),
            String::from_utf8_lossy(&record)
        );
    }

    drop(db);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
