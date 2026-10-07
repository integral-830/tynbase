//! BM-00 on profile P0: paired runs against stock PostgreSQL.

use std::fs;
use std::io::{BufWriter, Write as _};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Config, NoTls, Statement};

use crate::Fail;
use crate::stats::{self, Side};
use crate::trial::{self, Clock, Load, Writer};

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
    pub warmup: Duration,
    /// The timed run. Its delay applies to side B only.
    pub load: Load,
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

/// `ended` hears of every side as it ends: its letter, pair number, raw sample
/// file and summary, or no summary if it failed.
pub async fn paired(
    clock: &impl Clock,
    writer: &mut impl Writer,
    plan: &Plan,
    raw: &Path,
    ended: &mut impl FnMut(char, usize, &str, Option<Side>) -> Result<(), Fail>,
) -> Result<(), Fail> {
    for (index, first_to_last) in order(plan.pairs).into_iter().enumerate() {
        let pair = index + 1;
        for side in first_to_last.chars() {
            let name = format!("pair-{pair:03}-{side}.csv");
            let done = one(clock, writer, plan, &raw.join(&name), pair, side).await;
            let summary = done.as_ref().ok().cloned();
            ended(side, pair, &format!("raw/{name}"), summary)?;
            done?;
        }
    }
    Ok(())
}

/// One side of one pair: reset, warm up, then the timed load.
async fn one(
    clock: &impl Clock,
    writer: &mut impl Writer,
    plan: &Plan,
    file: &Path,
    pair: usize,
    side: char,
) -> Result<Side, Fail> {
    // Both sides of a pair change the same keys in the same order.
    let seed = SEED + pair as u64 - 1;
    writer.reset().await?;
    let warmup = Load {
        length: plan.warmup,
        checkpoint_at: None,
        delay: 0.0,
        ..plan.load.clone()
    };
    trial::run(clock, writer, &warmup, !seed, &mut |_| Ok(())).await?;
    let load = Load {
        delay: if side == 'B' { plan.load.delay } else { 0.0 },
        ..plan.load.clone()
    };
    let mut samples = Vec::new();
    let cpu_before = writer.cpu_ns().await;
    let log_before = writer.log_position().await?;
    // Written while the side runs, so a killed run keeps all but the last buffer.
    let mut out = BufWriter::new(fs::File::create(file)?);
    let header = "planned_ns,submitted_ns,first_write_ns,committed_ns,result_ns";
    writeln!(out, "{header}")?;
    let done = trial::run(clock, writer, &load, seed, &mut |s| {
        writeln!(
            out,
            "{},{},{},{},{}",
            s.planned, s.submitted, s.first_write, s.committed, s.result
        )?;
        samples.push(s);
        Ok(())
    })
    .await;
    out.flush()?;
    let skipped = done?;
    writer.end_checkpoint().await?;
    let log_after = writer.log_position().await?;
    let cpu_after = writer.cpu_ns().await;
    let used = |before: Option<u64>, after: Option<u64>| {
        before.zip(after).and_then(|(b, a)| a.checked_sub(b))
    };
    Ok(stats::summarize(
        pair,
        side,
        &samples,
        skipped,
        used(cpu_before, cpu_after),
        used(log_before, log_after),
    ))
}

/// CPU nanoseconds of the postmaster and its children, read on the database
/// host, because the harness may run on another one. Needs Linux and a role that
/// may read server files.
// shortcut: a process that ends inside a window, such as an autovacuum worker,
// loses its time. Read the cgroup counter if the host runs PostgreSQL in one.
const CPU_TIME: &str = r"
WITH server AS (
    SELECT split_part(regexp_replace(pg_read_file('/proc/' || pg_backend_pid() || '/stat'),
                                     '^.*\) ', ''), ' ', 2) AS postmaster
)
SELECT sum(split_part(pg_read_file('/proc/' || p.pid || '/schedstat', true), ' ', 1)::bigint)::bigint
FROM server, pg_ls_dir('/proc') AS p(pid)
WHERE CASE WHEN p.pid !~ '^[0-9]+$' THEN false
           ELSE p.pid = server.postmaster
                OR split_part(regexp_replace(pg_read_file('/proc/' || p.pid || '/stat', true),
                                             '^.*\) ', ''), ' ', 2) = server.postmaster
      END";

const KERNEL: &str = r"
SELECT btrim(pg_read_file('/proc/sys/kernel/ostype', true), E'\n') || ' ' ||
       btrim(pg_read_file('/proc/sys/kernel/osrelease', true), E'\n')";

/// A connection and the facts about the server behind it.
pub struct Server {
    client: Client,
    /// Kept to open further connections.
    config: Config,
    pub version: String,
    pub settings: Vec<(String, String)>,
    /// Kernel of the database host, not of this machine.
    pub kernel: Option<String>,
    /// Set once the CPU time could not be read.
    pub cpu_missed: bool,
}

/// A step before the first trial. It is a prerequisite, so it fails as usage.
async fn setup<T>(work: impl Future<Output = Result<T, tokio_postgres::Error>>) -> Result<T, Fail> {
    match tokio::time::timeout(STATEMENT, work).await {
        Ok(done) => done.map_err(|e| Fail::Usage(describe(&e))),
        Err(_) => Err(Fail::Usage("the server did not answer in time".into())),
    }
}

impl Server {
    /// The connection comes from the PG* variables.
    pub async fn connect(database: &str) -> Result<Server, Fail> {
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
        let (client, connection) = setup(config.connect(NoTls)).await?;
        // A lost connection shows up as an error of the next statement.
        tokio::spawn(connection);
        let version = setup(async {
            client
                .query_one("SELECT current_setting('server_version')", &[])
                .await?
                .try_get(0)
        })
        .await?;
        let settings = setup(async {
            client
                .query(
                    "SELECT name, setting FROM pg_settings WHERE name IN ('autovacuum', 'fsync', \
                     'full_page_writes', 'jit', 'max_wal_size', 'shared_buffers', \
                     'synchronous_commit', 'wal_level') ORDER BY name",
                    &[],
                )
                .await?
                .iter()
                .map(|r| Ok((r.try_get(0)?, r.try_get(1)?)))
                .collect()
        })
        .await?;
        // Not every server lets this be read. The record then says null.
        let kernel = setup(async { client.query_one(KERNEL, &[]).await?.try_get(0) })
            .await
            .unwrap_or_default();
        let mut server = Server {
            client,
            config,
            version,
            settings,
            kernel,
            cpu_missed: false,
        };
        server.cpu_time().await;
        Ok(server)
    }

    async fn cpu_time(&mut self) -> Option<u64> {
        let read = setup(async {
            let row = self.client.query_one(CPU_TIME, &[]).await?;
            row.try_get::<_, Option<i64>>(0)
        })
        .await;
        let time = read
            .ok()
            .flatten()
            .and_then(|t| u64::try_from(t).ok())
            .filter(|&t| t > 0);
        self.cpu_missed |= time.is_none();
        time
    }
}

pub struct Pg {
    pub server: Server,
    /// A second connection, so that a checkpoint runs while the load goes on.
    beside: Arc<Client>,
    checkpoint: Option<tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>>,
    update: Statement,
    pub max_key: i64,
}

impl Pg {
    /// Ready for timed updates on the `orders` table of the connected database.
    pub async fn new(server: Server) -> Result<Pg, Fail> {
        let update = setup(
            server
                .client
                .prepare("UPDATE orders SET status = $2 WHERE id = $1"),
        )
        .await?;
        let max_key = setup(async {
            server
                .client
                .query_one("SELECT coalesce((SELECT max(id) FROM orders), 0)", &[])
                .await?
                .try_get(0)
        })
        .await?;
        let (beside, connection) = setup(server.config.connect(NoTls)).await?;
        tokio::spawn(connection);
        Ok(Pg {
            beside: Arc::new(beside),
            checkpoint: None,
            server,
            update,
            max_key,
        })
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
        let client = &self.server.client;
        within(STATEMENT, "BEGIN", client.batch_execute("BEGIN")).await?;
        let params: [&(dyn ToSql + Sync); 2] = [&key, &status];
        let update = client.execute(&self.update, &params);
        match within(STATEMENT, "UPDATE", update).await? {
            1 => Ok(()),
            n => Err(Fail::Unfinished(format!("an update changed {n} rows"))),
        }
    }

    async fn commit(&mut self) -> Result<(), Fail> {
        let commit = self.server.client.batch_execute("COMMIT");
        within(STATEMENT, "COMMIT", commit).await
    }

    async fn reset(&mut self) -> Result<(), Fail> {
        let vacuum = self.server.client.batch_execute("VACUUM orders");
        within(RESET, "VACUUM", vacuum).await?;
        let checkpoint = self.server.client.batch_execute("CHECKPOINT");
        within(RESET, "CHECKPOINT", checkpoint).await
    }

    async fn cpu_ns(&mut self) -> Option<u64> {
        self.server.cpu_time().await
    }

    async fn log_position(&mut self) -> Result<Option<u64>, Fail> {
        let sql = "SELECT (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint";
        let ask = self.server.client.query_one(sql, &[]);
        let row = within(STATEMENT, "the log position", ask).await?;
        Ok(u64::try_from(row.try_get::<_, i64>(0)?).ok())
    }

    fn start_checkpoint(&mut self) {
        let beside = Arc::clone(&self.beside);
        self.checkpoint = Some(tokio::spawn(async move {
            beside.batch_execute("CHECKPOINT").await
        }));
    }

    async fn end_checkpoint(&mut self) -> Result<(), Fail> {
        let Some(running) = self.checkpoint.take() else {
            return Ok(());
        };
        match tokio::time::timeout(RESET, running).await {
            Ok(Ok(done)) => Ok(done?),
            Ok(Err(e)) => Err(Fail::Unfinished(e.to_string())),
            Err(_) => Err(Fail::Unfinished("CHECKPOINT passed its deadline".into())),
        }
    }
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
            warmup: Duration::from_micros(10),
            load: Load {
                length: Duration::from_millis(30),
                interval: Duration::from_nanos(2500),
                skip_after: Duration::from_millis(1),
                checkpoint_at: Some(Duration::from_millis(15)),
                delay,
                max_key: 1000,
            },
        };
        let mut sides = Vec::new();
        let writer = &mut FakeWriter(&clock, Rng(1));
        paired(&clock, writer, &plan, &dir, &mut |_, _, _, done| {
            sides.extend(done);
            Ok(())
        })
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
