//! BM-00 on profile P0: paired runs against stock PostgreSQL.

use std::fs;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::time::Duration;

use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Config, NoTls, Statement};

use crate::Fail;
use crate::stats::{self, Side};
use crate::trial::{self, Clock, Sample, Writer};

/// The fixture seed in versions.toml.
pub const SEED: u64 = 20_260_926;

/// A statement still running after this is a failure, so a hung server cannot
/// hang the run. Vacuum and checkpoint between sides get longer.
const STATEMENT: Duration = Duration::from_secs(30);
const RESET: Duration = Duration::from_secs(600);

async fn within<T>(
    limit: Duration,
    what: &str,
    work: impl Future<Output = Result<T, tokio_postgres::Error>>,
) -> Result<T, Fail> {
    match tokio::time::timeout(limit, work).await {
        Ok(done) => Ok(done?),
        Err(_) => Err(Fail::Unfinished(format!(
            "{what} passed its deadline of {limit:?}"
        ))),
    }
}

pub struct Plan {
    pub pairs: usize,
    pub length: Duration,
    pub warmup: Duration,
    /// Share added to the commit time of side B.
    pub delay: f64,
    pub max_key: i64,
}

/// Which side runs first in each pair: a random order fixed by the seed, with as
/// many AB as BA pairs (one more AB if the count is odd).
pub fn order(pairs: usize) -> Vec<&'static str> {
    let mut order: Vec<_> = (0..pairs).map(|i| ["AB", "BA"][i % 2]).collect();
    let mut rng = trial::Rng(SEED);
    // Fisher-Yates shuffle.
    for i in (1..pairs).rev() {
        order.swap(i, (rng.next() % (i as u64 + 1)) as usize);
    }
    order
}

pub async fn paired(
    clock: &impl Clock,
    writer: &mut impl Writer,
    plan: &Plan,
    raw: &Path,
    sides: &mut Vec<Side>,
) -> Result<(), Fail> {
    for (pair, first_to_last) in order(plan.pairs).into_iter().enumerate() {
        // Both sides of a pair change the same keys in the same order.
        let seed = SEED + pair as u64;
        for side in first_to_last.chars() {
            let delay = if side == 'B' { plan.delay } else { 0.0 };
            writer.reset().await?;
            let mut warm = Vec::new();
            trial::run(
                clock,
                writer,
                plan.warmup,
                0.0,
                plan.max_key,
                !seed,
                &mut warm,
            )
            .await?;
            let mut samples = Vec::new();
            let before = writer.cpu_ns();
            let done = trial::run(
                clock,
                writer,
                plan.length,
                delay,
                plan.max_key,
                seed,
                &mut samples,
            )
            .await;
            let after = writer.cpu_ns();
            // Written before the error is passed on, so a failed run keeps its samples.
            store(
                &raw.join(format!("pair-{:03}-{side}.csv", pair + 1)),
                &samples,
            )?;
            done?;
            let cpu = before.zip(after).and_then(|(b, a)| a.checked_sub(b));
            sides.push(stats::summarize(pair + 1, side, &samples, cpu));
        }
    }
    Ok(())
}

fn store(path: &Path, samples: &[Sample]) -> Result<(), Fail> {
    let mut out = BufWriter::new(fs::File::create(path)?);
    writeln!(out, "submitted_ns,first_write_ns,committed_ns,result_ns")?;
    for s in samples {
        writeln!(
            out,
            "{},{},{},{}",
            s.submitted, s.first_write, s.committed, s.result
        )?;
    }
    out.flush()?;
    Ok(())
}

pub struct Pg {
    client: Client,
    update: Statement,
    /// Set only when the server processes can be read from this machine.
    postmaster: Option<u32>,
    pub server: String,
    pub settings: Vec<(String, String)>,
    pub max_key: i64,
}

impl Pg {
    /// The connection comes from the PG* variables.
    pub async fn connect(database: &str) -> Result<Pg, Fail> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let port = var("PGPORT").map_or(Ok(5432), |p| p.parse());
        let mut config = Config::new();
        config
            .host(var("PGHOST").unwrap_or_else(|| "localhost".into()))
            .port(port.map_err(|_| Fail::Usage("PGPORT is not a port".into()))?)
            .dbname(database);
        if let Some(user) = var("PGUSER").or_else(|| var("USER")) {
            config.user(user);
        }
        if let Some(password) = var("PGPASSWORD") {
            config.password(password);
        }
        // Everything before the first trial is a prerequisite, so it fails as usage.
        let setup = async {
            let (client, connection) = config.connect(NoTls).await?;
            // A lost connection shows up as an error of the next statement.
            tokio::spawn(connection);
            let update = client
                .prepare("UPDATE orders SET status = $2 WHERE id = $1")
                .await?;
            let row = client
                .query_one(
                    "SELECT pg_backend_pid(), current_setting('server_version'), \
                     coalesce((SELECT max(id) FROM orders), 0)",
                    &[],
                )
                .await?;
            let settings = client
                .query(
                    "SELECT name, setting FROM pg_settings WHERE name IN ('autovacuum', 'fsync', \
                     'full_page_writes', 'jit', 'max_wal_size', 'shared_buffers', \
                     'synchronous_commit', 'wal_level') ORDER BY name",
                    &[],
                )
                .await?;
            let backend: i32 = row.try_get(0)?;
            Ok::<_, tokio_postgres::Error>(Pg {
                postmaster: u32::try_from(backend)
                    .ok()
                    .and_then(|pid| postmaster_of(pid, database)),
                server: row.try_get(1)?,
                max_key: row.try_get(2)?,
                settings: settings
                    .iter()
                    .map(|r| Ok((r.try_get(0)?, r.try_get(1)?)))
                    .collect::<Result<_, tokio_postgres::Error>>()?,
                client,
                update,
            })
        };
        match tokio::time::timeout(STATEMENT, setup).await {
            Ok(done) => done.map_err(|e| Fail::Usage(describe(&e))),
            Err(_) => Err(Fail::Usage("the server did not answer in time".into())),
        }
    }
}

pub fn describe(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!("{error}: {}", db.message()),
        None => error.to_string(),
    }
}

impl Writer for Pg {
    async fn write(&mut self, key: i64, status: i32) -> Result<(), Fail> {
        within(STATEMENT, "BEGIN", self.client.batch_execute("BEGIN")).await?;
        let params: [&(dyn ToSql + Sync); 2] = [&key, &status];
        let update = self.client.execute(&self.update, &params);
        match within(STATEMENT, "UPDATE", update).await? {
            1 => Ok(()),
            n => Err(Fail::Unfinished(format!("an update changed {n} rows"))),
        }
    }

    async fn commit(&mut self) -> Result<(), Fail> {
        within(STATEMENT, "COMMIT", self.client.batch_execute("COMMIT")).await
    }

    async fn reset(&mut self) -> Result<(), Fail> {
        let vacuum = self.client.batch_execute("VACUUM orders");
        within(RESET, "VACUUM", vacuum).await?;
        let checkpoint = self.client.batch_execute("CHECKPOINT");
        within(RESET, "CHECKPOINT", checkpoint).await
    }

    fn cpu_ns(&self) -> Option<u64> {
        cluster_cpu_ns(self.postmaster?)
    }
}

/// The second field after the name in brackets of /proc/<pid>/stat.
fn parent(pid: u32) -> Option<u32> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

/// The process title must name the database, so that a server on another
/// machine is never matched with an unrelated local process.
fn postmaster_of(backend: u32, database: &str) -> Option<u32> {
    let title = fs::read(format!("/proc/{backend}/cmdline")).ok()?;
    let title = String::from_utf8_lossy(&title);
    (title.starts_with("postgres:") && title.contains(database)).then_some(())?;
    parent(backend)
}

/// CPU time of the server and all its processes. Linux only.
// shortcut: a process that ends inside a window, such as an autovacuum worker,
// loses its time. Read the cgroup counter if the host runs PostgreSQL in one.
fn cluster_cpu_ns(postmaster: u32) -> Option<u64> {
    let mut total = 0;
    for entry in fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = entry.file_name().to_str().and_then(|n| n.parse().ok()) else {
            continue;
        };
        if pid != postmaster && parent(pid) != Some(postmaster) {
            continue;
        }
        if let Ok(text) = fs::read_to_string(format!("/proc/{pid}/schedstat")) {
            total += text.split_whitespace().next()?.parse::<u64>().ok()?;
        }
    }
    (total > 0).then_some(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::{judge, metrics};
    use crate::trial::Rng;
    use crate::trial::fake::{FakeClock, FakeWriter};

    /// Ten pairs through the real loop, interval and judgement on a fake clock.
    async fn fake_run(delay: f64) -> Result<stats::Judgement, Fail> {
        let dir =
            std::env::temp_dir().join(format!("tyn-bench-{}-{}", std::process::id(), delay > 0.0));
        fs::create_dir_all(&dir)?;
        let clock = FakeClock::default();
        let plan = Plan {
            pairs: 10,
            length: Duration::from_millis(25),
            warmup: Duration::from_micros(10),
            delay,
            max_key: 1000,
        };
        let mut sides = Vec::new();
        paired(
            &clock,
            &mut FakeWriter(&clock, Rng(1)),
            &plan,
            &dir,
            &mut sides,
        )
        .await?;
        let first = fs::read_to_string(dir.join("pair-001-A.csv"))?;
        fs::remove_dir_all(&dir)?;
        let a = sides.iter().find(|s| s.pair == 1 && s.side == 'A');
        assert_eq!(a.map(|a| a.commits + 1), Some(first.lines().count()));
        assert!(
            sides
                .iter()
                .all(|s| s.commits > 10_000 && s.p99_ns.is_some())
        );
        let found = metrics(&sides, SEED);
        assert_eq!(found.len(), 3, "no CPU time on a fake writer");
        Ok(judge(&sides, &found, delay > 0.0, false))
    }

    fn block_on<T>(work: impl Future<Output = T>) -> Result<T, Fail> {
        Ok(tokio::runtime::Builder::new_current_thread()
            .build()?
            .block_on(work))
    }

    #[test]
    fn a_hung_statement_is_a_failure() -> Result<(), Fail> {
        let done = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?
            .block_on(within::<()>(
                Duration::from_millis(10),
                "COMMIT",
                std::future::pending(),
            ));
        assert!(matches!(done, Err(Fail::Unfinished(why)) if why.starts_with("COMMIT")));
        Ok(())
    }

    #[test]
    fn a_ten_percent_delay_is_found() -> Result<(), Fail> {
        let judgement = block_on(fake_run(0.10))??;
        assert_eq!(judgement.detected, ["delay"]);
        Ok(())
    }

    #[test]
    fn equal_sides_detect_nothing() -> Result<(), Fail> {
        let judgement = block_on(fake_run(0.0))??;
        assert!(judgement.detected.is_empty(), "{judgement:?}");
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn process_cpu_is_readable() {
        assert!(parent(std::process::id()).is_some());
        assert!(cluster_cpu_ns(std::process::id()).is_some());
    }

    #[test]
    fn order_is_fixed_balanced_and_the_seed_matches_the_pin() {
        for pairs in [2, 9, 10, 30] {
            let first = order(pairs);
            let ab = first.iter().filter(|o| **o == "AB").count();
            assert_eq!((first.len(), ab), (pairs, pairs.div_ceil(2)));
            assert_eq!(first, order(pairs));
        }
        assert!(
            order(10).windows(2).any(|w| w[0] == w[1]),
            "not alternating"
        );
        let pins = include_str!("../../../versions.toml");
        assert!(pins.contains(&format!("seed = {SEED}\n")));
    }
}
