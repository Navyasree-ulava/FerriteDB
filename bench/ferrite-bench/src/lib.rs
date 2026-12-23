//! Benchmark harness for FerriteDB and the engines it is compared against.
//!
//! The harness is deliberately engine-agnostic: every engine is driven through
//! the same [`engines::KvEngine`] trait, with the same keys, values, operation
//! sequence (from a seeded generator) and durability setting. See
//! `docs/BENCHMARKING.md` for the methodology and the rules for publishing
//! numbers.

pub mod engines;
pub mod metrics;
pub mod report;
pub mod rng;
pub mod runner;
pub mod timeline;
pub mod workload;

/// Error type for the harness. Engines have unrelated error types, so they
/// are boxed at the adapter boundary.
pub type BenchError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Result alias for the harness.
pub type BenchResult<T> = Result<T, BenchError>;

/// Durability requested from every engine for timed writes.
///
/// The mapping onto each engine's own settings is documented in
/// `docs/BENCHMARKING.md` and in each adapter.
#[derive(Clone, Copy, PartialEq, Eq, Debug, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Durability {
    /// Every acknowledged write survives power loss.
    Sync,
    /// Writes reach the OS page cache; they survive a process crash only.
    Buffered,
}
