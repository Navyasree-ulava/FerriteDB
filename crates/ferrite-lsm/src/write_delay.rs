//! The proportional write delay: how much a write group must wait when
//! compaction is falling behind (`docs/WRITE-LATENCY.md`, section 3).
//!
//! Pressure `p` rises from 0 as L0 fills up between the slowdown and stop
//! triggers, or as the bytes waiting for compaction pass a soft limit. The
//! allowed write rate falls from `Options::delayed_write_rate` at `p` near 0
//! to a sixteenth of it at `p = 1`, and each group is charged its bytes at
//! that rate. Charges add up as debt, which is paid by sleeping once it
//! reaches [`SLEEP_FLOOR`], because short sleeps are not available on Windows.
//!
//! Everything here is arithmetic, so it can be tested without a clock; the
//! group-commit leader in `db.rs` does the sleeping.

use std::time::Duration;

use crate::NUM_LEVELS;
use crate::compaction::level_limit;
use crate::options::Options;
use crate::version_set::Version;

/// Debt is paid only once it reaches this, so that a sleep is never shorter
/// than the timer can deliver (a 1 ms sleep takes about 1.55 ms on Windows).
pub(crate) const SLEEP_FLOOR: Duration = Duration::from_millis(2);
/// The longest single sleep. Debt beyond it is paid by later groups, so a
/// leader is never held for long and shutdown is never kept waiting.
pub(crate) const MAX_SLEEP: Duration = Duration::from_millis(100);
/// At full pressure the rate is halved this many times (1/16).
const MAX_HALVINGS: f64 = 4.0;

/// Bytes waiting for compaction: all of L0 once it has reached its
/// compaction trigger, plus, for each level from L1 to the one above the
/// bottom, its bytes over its limit.
pub(crate) fn pending_compaction_bytes(version: &Version, opts: &Options) -> u64 {
    let bytes = |level: usize| -> u64 { version.files[level].iter().map(|f| f.file_size).sum() };
    let mut pending = 0u64;
    if version.files[0].len() >= opts.level0_file_compaction_trigger.max(1) {
        pending = pending.saturating_add(bytes(0));
    }
    for level in 1..NUM_LEVELS - 1 {
        pending = pending.saturating_add(bytes(level).saturating_sub(level_limit(opts, level)));
    }
    pending
}

/// Compaction pressure in `0..=1`; 0 means writes are not delayed.
pub(crate) fn pressure(level0_files: usize, pending_bytes: u64, opts: &Options) -> f64 {
    let slowdown = opts.level0_slowdown_writes_trigger;
    let p_l0 = if level0_files < slowdown {
        0.0
    } else {
        // In f64 so that a trigger of `usize::MAX` cannot overflow.
        let over = (level0_files - slowdown) as f64 + 1.0;
        let span = opts.level0_stop_writes_trigger.saturating_sub(slowdown) as f64 + 1.0;
        (over / span).min(1.0)
    };
    let soft = opts.soft_pending_compaction_bytes_limit.max(1) as f64;
    let p_pending = (pending_bytes as f64 / soft - 1.0).clamp(0.0, 1.0);
    p_l0.max(p_pending)
}

/// The write rate allowed at pressure `p`, in bytes per second.
pub(crate) fn write_rate(p: f64, opts: &Options) -> f64 {
    opts.delayed_write_rate.max(1) as f64 * (-MAX_HALVINGS * p.clamp(0.0, 1.0)).exp2()
}

/// The leader's write debt. Lives in the log state, which only the current
/// group-commit leader touches.
#[derive(Debug, Default)]
pub(crate) struct WriteDelay {
    /// Nanoseconds still owed; negative after oversleeping, as credit.
    debt_nanos: f64,
}

impl WriteDelay {
    /// Charges a group of `bytes` at pressure `p` and returns how long to
    /// sleep now, if the debt has reached [`SLEEP_FLOOR`]. Without pressure
    /// the debt (or credit) is forgotten and nothing is charged.
    pub(crate) fn charge(&mut self, p: f64, bytes: u64, opts: &Options) -> Option<Duration> {
        if p <= 0.0 {
            self.debt_nanos = 0.0;
            return None;
        }
        self.debt_nanos += bytes as f64 * 1e9 / write_rate(p, opts);
        if self.debt_nanos < SLEEP_FLOOR.as_nanos() as f64 {
            return None;
        }
        let nanos = self.debt_nanos.min(MAX_SLEEP.as_nanos() as f64);
        Some(Duration::from_nanos(nanos as u64))
    }

    /// Records a sleep that actually took `slept`. Oversleeping becomes
    /// credit, at most [`MAX_SLEEP`] of it, so it is not paid twice.
    pub(crate) fn paid(&mut self, slept: Duration) {
        let floor = -(MAX_SLEEP.as_nanos() as f64);
        self.debt_nanos = (self.debt_nanos - slept.as_nanos() as f64).max(floor);
    }

    #[cfg(test)]
    fn debt(&self) -> f64 {
        self.debt_nanos
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version_edit::FileMetaData;
    use ferrite_core::{InternalKey, SeqNo, ValueKind};
    use std::sync::Arc;

    const MIB: u64 = 1024 * 1024;

    fn opts() -> Options {
        Options {
            level0_file_compaction_trigger: 4,
            level0_slowdown_writes_trigger: 8,
            level0_stop_writes_trigger: 12,
            delayed_write_rate: 16 * MIB,
            soft_pending_compaction_bytes_limit: 1024 * MIB,
            max_bytes_for_level_base: 256 * MIB,
            level_size_multiplier: 10,
            ..Options::default()
        }
    }

    fn file(number: u64, size: u64) -> Arc<FileMetaData> {
        let key = InternalKey::new(b"k", SeqNo::new(number).unwrap(), ValueKind::Put);
        Arc::new(FileMetaData {
            number,
            file_size: size,
            smallest: key.clone(),
            largest: key,
            blob_refs: Vec::new(),
        })
    }

    #[test]
    fn no_pressure_below_the_triggers() {
        let o = opts();
        for l0 in 0..8 {
            assert_eq!(pressure(l0, 0, &o), 0.0);
            assert_eq!(pressure(l0, 1024 * MIB, &o), 0.0, "at the soft limit");
        }
        let mut d = WriteDelay::default();
        for _ in 0..1000 {
            assert_eq!(d.charge(0.0, 64 * MIB, &o), None);
        }
        assert_eq!(d.debt(), 0.0);
    }

    #[test]
    fn pressure_rises_with_level0_and_pending_bytes_and_is_bounded() {
        let o = opts();
        let mut last = 0.0;
        for l0 in 8..=20 {
            let p = pressure(l0, 0, &o);
            assert!(p > last || p == 1.0, "L0 {l0}: {p} after {last}");
            assert!(p <= 1.0);
            last = p;
        }
        assert_eq!(pressure(8, 0, &o), 0.2);
        assert_eq!(pressure(12, 0, &o), 1.0);
        let mut last = 0.0;
        for tenth in 11..=30 {
            let p = pressure(0, 1024 * MIB * tenth / 10, &o);
            assert!(p > last || p == 1.0, "{tenth}/10 of the limit: {p}");
            assert!(p <= 1.0);
            last = p;
        }
        assert_eq!(pressure(0, 2048 * MIB, &o), 1.0);
        // The larger of the two wins.
        assert_eq!(pressure(12, 1536 * MIB, &o), 1.0);
        assert_eq!(pressure(8, 1536 * MIB, &o), 0.5);
        assert_eq!(pressure(0, u64::MAX, &o), 1.0);
    }

    #[test]
    fn disabled_triggers_give_no_pressure() {
        let o = Options {
            level0_slowdown_writes_trigger: usize::MAX,
            level0_stop_writes_trigger: usize::MAX,
            soft_pending_compaction_bytes_limit: u64::MAX,
            ..opts()
        };
        assert_eq!(pressure(1000, 1 << 50, &o), 0.0);
        // A slowdown trigger without a stop: pressure barely rises.
        let o = Options {
            level0_stop_writes_trigger: usize::MAX,
            ..opts()
        };
        let p = pressure(1000, 0, &o);
        assert!(p > 0.0 && p < 1e-10, "{p}");
    }

    #[test]
    fn rate_falls_from_full_to_a_sixteenth() {
        let o = opts();
        let full = (16 * MIB) as f64;
        assert_eq!(write_rate(0.0, &o), full);
        assert_eq!(write_rate(1.0, &o), full / 16.0);
        assert_eq!(write_rate(0.5, &o), full / 4.0);
        assert_eq!(write_rate(7.0, &o), full / 16.0, "clamped");
        let mut last = f64::INFINITY;
        for l0 in 8..=12 {
            let rate = write_rate(pressure(l0, 0, &o), &o);
            assert!(rate < last);
            last = rate;
        }
    }

    #[test]
    fn debt_is_paid_in_sleeps_of_at_least_the_floor() {
        let o = opts();
        let p = 1.0; // 1 MiB/s: 1 KiB costs ~0.98 ms
        let mut d = WriteDelay::default();
        assert_eq!(d.charge(p, 1024, &o), None);
        assert_eq!(d.charge(p, 1024, &o), None, "1.95 ms is below the floor");
        let sleep = d.charge(p, 1024, &o).expect("2.9 ms is due");
        let owed = 3.0 * 1024.0 * 1e9 / MIB as f64;
        assert_eq!(sleep.as_nanos(), owed as u128);
        // Slept exactly: nothing is left.
        d.paid(sleep);
        assert!(d.debt().abs() < 1.0);
        // Overslept by 1 ms: the next ~1 KiB is free.
        let sleep = d.charge(p, 3 * 1024, &o).unwrap();
        d.paid(sleep + Duration::from_millis(1));
        assert!(d.debt() < 0.0);
        assert_eq!(d.charge(p, 1024, &o), None);
        assert!(d.debt().abs() < 0.1e6, "{}", d.debt());
        // Pressure going away forgets debt and credit.
        assert_eq!(d.charge(0.0, 1024, &o), None);
        assert_eq!(d.debt(), 0.0);
    }

    #[test]
    fn a_sleep_is_capped_and_the_rest_carried_over() {
        let o = opts();
        let mut d = WriteDelay::default();
        // 1 MiB at 1 MiB/s is a second of debt.
        let sleep = d.charge(1.0, MIB, &o).unwrap();
        assert_eq!(sleep, MAX_SLEEP);
        d.paid(sleep);
        let sleep = d.charge(1.0, 0, &o).unwrap();
        assert_eq!(sleep, MAX_SLEEP, "still 0.9 s owed");
        // Credit is capped too.
        let mut d = WriteDelay::default();
        d.charge(1.0, 3 * 1024, &o).unwrap();
        d.paid(Duration::from_secs(10));
        assert_eq!(d.debt(), -(MAX_SLEEP.as_nanos() as f64));
    }

    #[test]
    fn bigger_groups_pay_more() {
        let o = opts();
        let p = pressure(10, 0, &o);
        let mut small = WriteDelay::default();
        let mut big = WriteDelay::default();
        small.charge(p, 100, &o);
        big.charge(p, 100_000, &o);
        assert!((big.debt() / small.debt() - 1000.0).abs() < 1e-6);
    }

    /// A fake clock: groups of 16 KiB, each sleep overshooting by 0.55 ms or
    /// rounded up to a 15.6 ms tick. Over a long run the time slept matches
    /// the bytes written at the rate, whatever the timer does.
    #[test]
    fn total_sleep_tracks_bytes_over_rate_with_a_coarse_timer() {
        let o = opts();
        let ticks: [fn(Duration) -> Duration; 2] = [
            |d| d + Duration::from_micros(550),
            |d| {
                let tick = 15_600_000u128;
                Duration::from_nanos((d.as_nanos().div_ceil(tick) * tick) as u64)
            },
        ];
        for sleep_for in ticks {
            for l0 in [8, 10, 12] {
                let p = pressure(l0, 0, &o);
                let mut d = WriteDelay::default();
                let (mut slept, mut sleeps) = (Duration::ZERO, 0);
                let groups = 20_000u64;
                for _ in 0..groups {
                    if let Some(want) = d.charge(p, 16 * 1024, &o) {
                        assert!(want >= SLEEP_FLOOR && want <= MAX_SLEEP);
                        let actual = sleep_for(want);
                        d.paid(actual);
                        slept += actual;
                        sleeps += 1;
                    }
                }
                let owed = (groups * 16 * 1024) as f64 / write_rate(p, &o);
                let error = (slept.as_secs_f64() - owed).abs();
                // Off by at most what is still owed or credited.
                assert!(
                    error <= MAX_SLEEP.as_secs_f64(),
                    "L0 {l0}: {slept:?} vs {owed}"
                );
                if l0 == 8 {
                    // 16 KiB at ~9 MiB/s is ~1.7 ms, below the floor.
                    assert!(sleeps < groups * 9 / 10, "sleeps are batched: {sleeps}");
                }
            }
        }
    }

    #[test]
    fn pending_bytes_count_level0_at_its_trigger_and_levels_over_their_limits() {
        let o = Options {
            max_bytes_for_level_base: 100,
            level_size_multiplier: 10,
            ..opts()
        };
        let mut v = Version::default();
        v.files[0] = (1..=3).map(|n| file(n, 50)).collect();
        assert_eq!(pending_compaction_bytes(&v, &o), 0, "below the trigger");
        v.files[0].push(file(4, 50));
        assert_eq!(pending_compaction_bytes(&v, &o), 200);
        v.files[1] = vec![file(5, 60), file(6, 60)]; // 20 over 100
        v.files[2] = vec![file(7, 900)]; // under 1000
        v.files[NUM_LEVELS - 1] = vec![file(8, u64::MAX)]; // the bottom never counts
        assert_eq!(pending_compaction_bytes(&v, &o), 220);
        v.files[2].push(file(9, 150)); // 50 over
        assert_eq!(pending_compaction_bytes(&v, &o), 270);
    }
}
