//! The timed loop: one writer, one single-row update per transaction.

use std::time::{Duration, Instant};

use crate::Fail;

/// Times in nanoseconds on one monotonic clock.
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    /// When the schedule said the request should be sent.
    pub planned: u64,
    pub submitted: u64,
    pub first_write: u64,
    pub committed: u64,
    pub result: u64,
}

impl Sample {
    /// Commit time runs from the planned send time until COMMIT has returned, so
    /// a request that waits behind a slow one counts that wait. It holds three
    /// round trips (BEGIN, UPDATE, COMMIT).
    /// COMMIT alone is `committed - first_write` in the raw samples.
    pub fn commit_ns(&self) -> u64 {
        self.committed - self.planned
    }
}

pub trait Clock {
    fn now(&self) -> u64;
    fn wait_until(&self, at: u64);
}

pub struct Monotonic(pub Instant);

impl Clock for Monotonic {
    fn now(&self) -> u64 {
        u64::try_from(self.0.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Busy wait, because a timer is far coarser than a commit.
    fn wait_until(&self, at: u64) {
        while self.now() < at {
            std::hint::spin_loop();
        }
    }
}

/// SplitMix64.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

pub trait Writer {
    /// Opens a transaction and changes exactly one row, or fails.
    async fn write(&mut self, key: i64, status: i32) -> Result<(), Fail>;
    async fn commit(&mut self) -> Result<(), Fail>;
    /// Bring the server to the same state before each side.
    async fn reset(&mut self) -> Result<(), Fail> {
        Ok(())
    }
    /// Server CPU time used so far, if it can be read.
    async fn cpu_ns(&mut self) -> Option<u64> {
        None
    }
    /// Bytes of log written so far, if it can be read.
    async fn log_position(&mut self) -> Result<Option<u64>, Fail> {
        Ok(None)
    }
    /// Start a checkpoint beside the load, without waiting for it.
    fn start_checkpoint(&mut self) {}
    /// Wait for the checkpoint that was started, if any.
    async fn end_checkpoint(&mut self) -> Result<(), Fail> {
        Ok(())
    }
}

/// Keys 11 and up, so the four keys the test cases use stay as loaded.
const FIRST_KEY: i64 = 11;

/// The load of one run: requests are planned at a fixed rate.
#[derive(Debug, Clone)]
pub struct Load {
    pub length: Duration,
    /// Time between two planned sends.
    pub interval: Duration,
    /// A request that is later than this is not sent, and counts as skipped.
    pub skip_after: Duration,
    /// When the one forced checkpoint starts, from the start of the run.
    pub checkpoint_at: Option<Duration>,
    /// Share added to the time of each transaction.
    pub delay: f64,
    pub max_key: i64,
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Send the planned requests and return how many were skipped. Each sample goes
/// to `keep` as it finishes, so a run that stops keeps what it had.
pub async fn run(
    clock: &impl Clock,
    writer: &mut impl Writer,
    load: &Load,
    seed: u64,
    keep: &mut impl FnMut(Sample) -> Result<(), Fail>,
) -> Result<u64, Fail> {
    let keys = u64::try_from(load.max_key - FIRST_KEY + 1).unwrap_or(0);
    if keys == 0 {
        return Err(Fail::Usage("orders needs a key of 11 or more".into()));
    }
    let mut rng = Rng(seed);
    let start = clock.now();
    let end = start + nanos(load.length);
    let interval = nanos(load.interval).max(1);
    let skip_after = nanos(load.skip_after);
    let mut checkpoint = load.checkpoint_at.map(|at| start + nanos(at));
    let mut skipped = 0;
    for planned in (0..).map(|i| start + i * interval) {
        if planned >= end {
            break;
        }
        // Drawn for skipped requests too, so both sides of a pair stay on the same keys.
        let r = rng.next();
        clock.wait_until(planned);
        if checkpoint.is_some_and(|at| planned >= at) {
            writer.start_checkpoint();
            checkpoint = None;
        }
        let submitted = clock.now();
        if submitted >= end || submitted - planned > skip_after {
            skipped += 1;
            continue;
        }
        let key = FIRST_KEY + i64::try_from(r % keys).unwrap_or(0);
        writer.write(key, (r >> 62) as i32).await?;
        let first_write = clock.now();
        writer.commit().await?;
        if load.delay > 0.0 {
            let took = clock.now() - submitted;
            clock.wait_until(submitted + took + (took as f64 * load.delay) as u64);
        }
        let committed = clock.now();
        keep(Sample {
            planned,
            submitted,
            first_write,
            committed,
            result: clock.now(),
        })?;
    }
    Ok(skipped)
}

#[cfg(test)]
pub mod fake {
    use std::cell::Cell;

    use super::*;

    #[derive(Default)]
    pub struct FakeClock(pub Cell<u64>);

    impl Clock for FakeClock {
        fn now(&self) -> u64 {
            self.0.get()
        }

        fn wait_until(&self, at: u64) {
            self.0.set(self.now().max(at));
        }
    }

    /// Each step takes about a microsecond, with up to 2% of seeded noise.
    pub struct FakeWriter<'a>(pub &'a FakeClock, pub Rng);

    impl FakeWriter<'_> {
        fn step(&mut self) {
            let took = 1000 + self.1.next() % 20;
            self.0.0.set(self.0.now() + took);
        }
    }

    impl Writer for FakeWriter<'_> {
        async fn write(&mut self, key: i64, _status: i32) -> Result<(), Fail> {
            assert!(key >= FIRST_KEY);
            self.step();
            Ok(())
        }

        async fn commit(&mut self) -> Result<(), Fail> {
            self.step();
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::FakeClock;
    use super::*;

    /// Takes 100 ns for a commit, and 5 µs for the third one.
    struct Stall<'a> {
        clock: &'a FakeClock,
        commits: u32,
        checkpoints: Vec<u64>,
    }

    impl Writer for Stall<'_> {
        async fn write(&mut self, _key: i64, _status: i32) -> Result<(), Fail> {
            Ok(())
        }

        async fn commit(&mut self) -> Result<(), Fail> {
            self.commits += 1;
            let took = if self.commits == 3 { 5_000 } else { 100 };
            self.clock.0.set(self.clock.now() + took);
            Ok(())
        }

        fn start_checkpoint(&mut self) {
            self.checkpoints.push(self.clock.now());
        }
    }

    #[test]
    fn fixed_rate_planned_time_skips_and_one_checkpoint() -> Result<(), Fail> {
        let clock = FakeClock::default();
        let mut writer = Stall {
            clock: &clock,
            commits: 0,
            checkpoints: vec![],
        };
        let load = Load {
            length: Duration::from_nanos(10_000),
            interval: Duration::from_nanos(1_000),
            skip_after: Duration::from_nanos(2_500),
            checkpoint_at: Some(Duration::from_nanos(9_000)),
            delay: 0.0,
            max_key: 20,
        };
        let mut out = Vec::new();
        let skipped = tokio::runtime::Builder::new_current_thread()
            .build()?
            .block_on(run(&clock, &mut writer, &load, 1, &mut |sample| {
                out.push(sample);
                Ok(())
            }))?;
        // The third request ends at 7000. Those planned for 3000 and 4000 are too late.
        assert_eq!(skipped, 2);
        let times: Vec<u64> = out.iter().map(Sample::commit_ns).collect();
        assert_eq!(times, [100, 100, 5_000, 2_100, 1_200, 300, 100, 100]);
        assert_eq!(writer.checkpoints, [9_000]);
        Ok(())
    }
}
