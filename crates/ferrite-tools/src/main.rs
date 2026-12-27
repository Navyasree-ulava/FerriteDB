//! `ferrite-tools`: look inside the files of a FerriteDB database.

use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::process::ExitCode;

use ferrite_core::Error;
use ferrite_lsm::Options;

const USAGE: &str = "usage: ferrite-tools <command> <file>
       ferrite-tools repair <damaged database> <new directory>

commands:
  wal-dump       the writes in a log file (NNNNNN.log)
  manifest-dump  the history of a MANIFEST file
  sst-dump       the entries of a table file (NNNNNN.sst)
  repair         copy what can be read into a new database

The files that are read are not changed. Run these on a database that no program has open.";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [command, damaged, new] = args.as_slice()
        && command == "repair"
    {
        return repair(damaged, new);
    }
    let [command, file] = args.as_slice() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let dump = match command.as_str() {
        "wal-dump" => ferrite_tools::wal_dump,
        "manifest-dump" => ferrite_tools::manifest_dump,
        "sst-dump" => ferrite_tools::sst_dump,
        _ => {
            eprintln!("unknown command {command:?}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let mut out = BufWriter::new(io::stdout().lock());
    // What was read before any damage is still printed.
    let result = dump(Path::new(file), &mut out);
    let result = result.and(out.flush().map_err(Error::from));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        // The output was piped to a program that stopped reading.
        Err(Error::Io(e)) if e.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{file}: {e}");
            ExitCode::FAILURE
        }
    }
}

fn repair(damaged: &str, new: &str) -> ExitCode {
    match ferrite_lsm::repair(damaged, new, Options::default()) {
        Ok(report) => {
            println!(
                "read {} tables and {} logs, wrote {} keys to {new}",
                report.tables, report.logs, report.keys
            );
            for problem in &report.problems {
                println!("{problem}");
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("repair failed: {e}");
            ExitCode::FAILURE
        }
    }
}
