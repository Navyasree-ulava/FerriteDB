//! Any bytes as the body of a log record.
#![no_main]

use ferrite_lsm::WriteBatch;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(batch) = WriteBatch::from_encoded(data.to_vec()) {
        assert_eq!(batch.iter().count(), batch.len());
        let _ = batch.sequence();
    }
});
