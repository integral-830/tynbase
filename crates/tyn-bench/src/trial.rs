//! The timed loop: one writer, one single-row update per transaction.

use std::time::{Duration, Instant};

use crate::Fail;

/// Times in nanoseconds on one monotonic clock.
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    pub submitted: u64,
    pub first_write: u64,
    pub committed: u64,
    pub result: u64,
}

impl Sample {
    /// Commit time is the whole transaction as the client sees it: from before
    /// BEGIN is sent until COMMIT has returned, three round trips (BEGIN, UPDATE,
    /// COMMIT). The protocol's timer starts when the client sends the request.
    /// COMMIT alone is `committed - first_write` in the raw samples.
    pub fn commit_ns(&self) -> u64 {
        self.committed - self.submitted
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
}

/// Keys 11 and up, so the four keys the test cases use stay as loaded.
const FIRST_KEY: i64 = 11;

/// Run transactions for `length`. `delay` stretches each commit time by that
/// share. Samples go into `out` as they finish, so a failed run keeps them.
pub async fn run(
    clock: &impl Clock,
    writer: &mut impl Writer,
    length: Duration,
    delay: f64,
    max_key: i64,
    seed: u64,
    out: &mut Vec<Sample>,
) -> Result<(), Fail> {
    let keys = u64::try_from(max_key - FIRST_KEY + 1).unwrap_or(0);
    if keys == 0 {
        return Err(Fail::Usage("orders needs a key of 11 or more".into()));
    }
    let mut rng = Rng(seed);
    let end = clock.now() + u64::try_from(length.as_nanos()).unwrap_or(u64::MAX);
    while clock.now() < end {
        let r = rng.next();
        let key = FIRST_KEY + i64::try_from(r % keys).unwrap_or(0);
        let submitted = clock.now();
        writer.write(key, (r >> 62) as i32).await?;
        let first_write = clock.now();
        writer.commit().await?;
        if delay > 0.0 {
            let took = clock.now() - submitted;
            clock.wait_until(submitted + took + (took as f64 * delay) as u64);
        }
        let committed = clock.now();
        out.push(Sample {
            submitted,
            first_write,
            committed,
            result: clock.now(),
        });
    }
    Ok(())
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
