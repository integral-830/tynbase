//! `tynbase-bench`, the timing harness. The interface is in docs/testing.md.
//! Run it from the repository root.

mod bench;
mod record;
mod stats;
mod trial;

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::stats::{Judgement, Status};

const TOOL: &str = "tyn-bench/1";
const USAGE: &str = "usage: tynbase-bench run <BM-00|fixture-load> --profile P0 --host <id> \
                     --database tyn_<name> [--pairs <n>] [--seconds <n>] [--inject delay:0.10|wrong-row] \
                     [--beside <port of a second server>]\n\
                     or:    tynbase-bench compare <record-a> <record-b> [<record-a> <record-b>]...";
/// The step that paired runs and their records belong to.
const STEP: &str = "S001";
/// BM-00 takes ten pairs: of five minutes for the A/A run, of 30 seconds to
/// detect the delay, after 60 seconds of warm-up per side. fixture-load takes
/// 30 loads.
const PAIRS: usize = 10;
/// The side-by-side run of BM-00 takes thirty.
const BESIDE_PAIRS: usize = 30;
const SECONDS: u64 = 300;
const DETECT_SECONDS: u64 = 30;
const WARMUP: u64 = 60;
const LOADS: usize = 30;

#[derive(Debug)]
pub enum Fail {
    Usage(String),
    Unfinished(String),
}

impl From<std::io::Error> for Fail {
    fn from(e: std::io::Error) -> Self {
        Fail::Unfinished(e.to_string())
    }
}

impl From<tokio_postgres::Error> for Fail {
    fn from(e: tokio_postgres::Error) -> Self {
        Fail::Unfinished(bench::describe(&e))
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Inject {
    Delay,
    WrongRow,
}

#[derive(Debug)]
struct Args {
    benchmark: String,
    profile: String,
    host: String,
    database: String,
    pairs: Option<usize>,
    seconds: Option<u64>,
    inject: Option<Inject>,
    /// Port of the second server of a side-by-side run.
    beside: Option<u16>,
}

impl Args {
    /// Pairs of a full BM-00 run.
    fn full_pairs(&self) -> usize {
        if self.beside.is_some() {
            BESIDE_PAIRS
        } else {
            PAIRS
        }
    }

    /// Measured seconds per side of a full BM-00 run.
    fn full_seconds(&self) -> u64 {
        if self.inject == Some(Inject::Delay) {
            DETECT_SECONDS
        } else {
            SECONDS
        }
    }

    /// Measured and warm-up seconds per side. A shortened run also warms up less.
    fn timing(&self) -> (u64, u64) {
        let seconds = self.seconds.unwrap_or(self.full_seconds());
        if seconds < self.full_seconds() {
            (seconds, seconds.min(WARMUP))
        } else {
            (seconds, WARMUP)
        }
    }

    /// The options alone make this run no evidence for a limit.
    fn shortened(&self) -> bool {
        if self.inject == Some(Inject::WrongRow) {
            false
        } else if self.benchmark == "BM-00" {
            self.timing().0 < self.full_seconds()
                || self.pairs.is_some_and(|p| p < self.full_pairs())
        } else {
            self.seconds.is_some() || self.pairs.is_some_and(|p| p < LOADS)
        }
    }
}

fn word(text: &str, extra: &str) -> bool {
    (1..=64).contains(&text.len())
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || extra.contains(c))
}

fn parse(args: &[String]) -> Result<Args, Fail> {
    let usage = |what: &str| Fail::Usage(what.into());
    let [command, benchmark, rest @ ..] = args else {
        return Err(usage("missing command"));
    };
    if command != "run" || !["BM-00", "fixture-load"].contains(&benchmark.as_str()) {
        return Err(usage("unknown command or benchmark"));
    }
    let (mut profile, mut host, mut database) = (None, None, None);
    let (mut pairs, mut seconds, mut inject) = (None, None, None);
    let mut beside = None;
    for flag in rest.chunks(2) {
        let [name, value] = flag else {
            return Err(usage("a flag without a value"));
        };
        let number = |range: std::ops::RangeInclusive<u64>| {
            value
                .parse()
                .ok()
                .filter(|n| range.contains(n))
                .ok_or_else(|| usage("a number is out of range"))
        };
        let repeated = match name.as_str() {
            "--profile" => profile.replace(value.clone()).is_some(),
            "--host" => host.replace(value.clone()).is_some(),
            "--database" => database.replace(value.clone()).is_some(),
            // The protocol allows no more than 120 pairs.
            "--pairs" => pairs.replace(number(2..=120)? as usize).is_some(),
            "--seconds" => seconds.replace(number(1..=3600)?).is_some(),
            "--inject" => {
                let fault = match value.as_str() {
                    "delay:0.10" => Inject::Delay,
                    "wrong-row" => Inject::WrongRow,
                    _ => return Err(usage("unknown injection")),
                };
                inject.replace(fault).is_some()
            }
            "--beside" => beside.replace(number(1..=65535)? as u16).is_some(),
            _ => return Err(usage("unknown flag")),
        };
        if repeated {
            return Err(usage("a flag is given twice"));
        }
    }
    let (Some(profile), Some(host), Some(database)) = (profile, host, database) else {
        return Err(usage("--profile, --host and --database are needed"));
    };
    if profile != "P0" {
        return Err(usage("unknown profile"));
    }
    if !word(&host, "._-") {
        return Err(usage(
            "a host id is 1 to 64 letters, digits, '.', '_' or '-'",
        ));
    }
    let tail = database.strip_prefix("tyn_").unwrap_or("");
    if !word(tail, "_") || tail.len() > 59 || tail.chars().any(|c| c.is_ascii_uppercase()) {
        return Err(usage("the database name must be tyn_ and a-z, 0-9 or _"));
    }
    if benchmark == "fixture-load" && inject.is_some() {
        return Err(usage("fixture-load takes no injection"));
    }
    if beside.is_some() && (benchmark != "BM-00" || inject.is_some()) {
        return Err(usage("--beside is for BM-00 without an injection"));
    }
    Ok(Args {
        beside,
        benchmark: benchmark.clone(),
        profile,
        host,
        database,
        pairs,
        seconds,
        inject,
    })
}

/// Output of a program, or nothing if it cannot be had.
fn ask(program: &str, args: &[&str]) -> Option<String> {
    let done = Command::new(program).args(args).output().ok()?;
    done.status
        .success()
        .then(|| String::from_utf8_lossy(&done.stdout).trim().to_string())
}

fn unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}

/// Run a Python tool of this repository. Returns its exit code and last line.
fn python(root: &Path, args: &[&str]) -> Result<(Option<i32>, Value), Fail> {
    let done = Command::new("python3")
        .arg("-B")
        .args(args)
        .current_dir(root)
        .output()
        .map_err(|e| Fail::Usage(format!("cannot start python3: {e}")))?;
    std::io::stderr().write_all(&done.stderr)?;
    let text = String::from_utf8_lossy(&done.stdout);
    let last = text.lines().last().unwrap_or("");
    Ok((
        done.status.code(),
        serde_json::from_str(last).unwrap_or(Value::Null),
    ))
}

/// Accept a tool's result only if its exit code and status agree.
fn accept(code: Option<i32>, line: &Value) -> Result<bool, Fail> {
    match (code, line["status"].as_str()) {
        (Some(0), Some("match")) => Ok(true),
        (Some(1), Some("mismatch")) => Ok(false),
        (Some(2), Some("usage")) => Err(Fail::Usage("a tool reports wrong usage".into())),
        _ => Err(Fail::Unfinished(format!("a tool ended with {code:?}"))),
    }
}

/// BM-00.b, second half: the checker must notice a row changed behind its back.
/// K01 does not touch order 8.
fn wrong_row(root: &Path, dir: &Path, record: &mut Map<String, Value>) -> Result<Judgement, Fail> {
    let oracle = "tools/oracle/check.py";
    if !root.join(oracle).is_file() {
        return Err(Fail::Usage(format!("{oracle} is missing")));
    }
    // A case that fails on its own would make the tampered result meaningless.
    let (code, line) = python(root, &[oracle, "k01"])?;
    record.insert("oracle_untampered".into(), line.clone());
    if !matches!(accept(code, &line), Ok(true)) {
        let why = "k01 does not match without --tamper";
        return Err(Fail::Unfinished(why.into()));
    }
    let tamper = dir.join("tamper.sql");
    fs::write(&tamper, "UPDATE orders SET status = 3 WHERE id = 8;\n")?;
    let tamper = tamper.to_string_lossy();
    let (code, line) = python(root, &[oracle, "k01", "--tamper", &tamper])?;
    record.insert("oracle".into(), line.clone());
    let noticed = !accept(code, &line)?
        && line["detected"]
            .as_array()
            .is_some_and(|d| d.iter().any(|x| x == "wrong_row"));
    Ok(Judgement {
        status: Status::Mismatch,
        detected: if noticed { vec!["wrong_row"] } else { vec![] },
        note: if noticed {
            String::new()
        } else {
            "wrong row not detected".into()
        },
    })
}

/// Load the fixture again and again and require one checksum.
fn fixture_load(
    args: &Args,
    raw: &Path,
    record: &mut Map<String, Value>,
) -> Result<Judgement, Fail> {
    let loads = args.pairs.unwrap_or(LOADS);
    let mut command = vec!["fixtures/orders/generate.py", "--database", &args.database];
    // The shortened form loads a small table instead of 1 GiB.
    command.extend(if args.seconds.is_some() {
        &["--rows", "10000"][..]
    } else {
        &["--full"][..]
    });
    record.insert("loads".into(), loads.into());
    let mut out = fs::File::create(raw.join("loads.csv"))?;
    writeln!(out, "load,nanoseconds,checksum")?;
    let mut first = None;
    let mut differ = false;
    for load in 1..=loads {
        let start = Instant::now();
        let (code, line) = python(Path::new("."), &command)?;
        let took = start.elapsed().as_nanos();
        let checksum = line["checksum"].as_str().map(str::to_string);
        let (true, Some(checksum)) = (accept(code, &line)?, checksum) else {
            return Err(Fail::Unfinished("generate.py gave no checksum".into()));
        };
        writeln!(out, "{load},{took},{checksum}")?;
        record.insert("server".into(), line["server"].clone());
        record.insert("rows".into(), line["rows"].clone());
        differ |= *first.get_or_insert_with(|| checksum.clone()) != checksum;
    }
    record.insert("checksum".into(), json!(first));
    let (status, detected, note) = if differ {
        (Status::Mismatch, vec!["checksum"], "loads differ")
    } else if args.shortened() {
        let note = "shortened run, never a pass for a limit";
        (Status::Inconclusive, vec![], note)
    } else {
        (Status::Match, vec![], "")
    };
    Ok(Judgement {
        status,
        detected,
        note: note.into(),
    })
}

/// The server version pinned in versions.toml.
fn pinned_server(pins: &str) -> Option<&str> {
    pins.split_once("\n[postgresql]\n")?
        .1
        .lines()
        .find_map(|line| line.strip_prefix("version = \""))?
        .strip_suffix('"')
}

const CPU_MISSED: &str = "server CPU time cannot be read";
const NOT_PINNED: &str = "the two servers are not pinned to separate cores";

type Cores = Option<std::collections::BTreeSet<i32>>;

/// Both CPU sets are known and share no CPU.
fn separate((a, b): &(Cores, Cores)) -> bool {
    matches!((a, b), (Some(a), Some(b)) if a.is_disjoint(b))
}

/// Why this build and server can never pass a limit.
fn not_evidence(
    debug: bool,
    server: &str,
    settings: &[(String, String)],
    pinned: Option<&str>,
    cpu_missed: bool,
) -> Vec<String> {
    let mut why = Vec::new();
    if debug {
        why.push("debug build of the harness".to_string());
    }
    let version = server.split_whitespace().next();
    if version.is_none() || version != pinned {
        why.push(format!(
            "server {server} is not the version in versions.toml"
        ));
    }
    if !settings.iter().any(|(n, v)| n == "fsync" && v == "on") {
        why.push("fsync is not on".to_string());
    }
    if cpu_missed {
        why.push(CPU_MISSED.to_string());
    }
    why
}

/// A pass becomes inconclusive if there is a reason against it.
fn gate(mut judgement: Judgement, why: &[String]) -> Judgement {
    if judgement.status == Status::Match && !why.is_empty() {
        judgement.status = Status::Inconclusive;
        judgement.note = why.join(", ");
    }
    judgement
}

/// How a profile in bench/profiles/ loads the server.
#[derive(Debug, Serialize, Deserialize)]
struct Profile {
    profile: String,
    rate_per_second: u32,
    skip_after_ms: u64,
    /// The one checkpoint starts after this share of the run.
    checkpoint_at_share: f64,
}

fn profile(text: &str, id: &str) -> Result<Profile, Fail> {
    serde_json::from_str::<Profile>(text)
        .ok()
        .filter(|p| p.profile == id && (1..=1_000_000).contains(&p.rate_per_second))
        .filter(|p| (0.0..1.0).contains(&p.checkpoint_at_share))
        .ok_or_else(|| Fail::Usage(format!("the file of profile {id} is not valid")))
}

/// BM-00 with paired timed runs.
async fn timed(
    args: &Args,
    profile: &Profile,
    mut why: Vec<String>,
    pg: &mut bench::Pg,
    dir: &Path,
    record: &mut Map<String, Value>,
) -> Result<Judgement, Fail> {
    let pairs = args.pairs.unwrap_or(args.full_pairs());
    let (seconds, warmup) = args.timing();
    let injected = args.inject == Some(Inject::Delay);
    let length = Duration::from_secs(seconds);
    let plan = bench::Plan {
        pairs,
        warmup: Duration::from_secs(warmup),
        load: trial::Load {
            length,
            interval: Duration::from_secs(1) / profile.rate_per_second,
            skip_after: Duration::from_millis(profile.skip_after_ms),
            checkpoint_at: Some(length.mul_f64(profile.checkpoint_at_share)),
            delay: if injected { 0.10 } else { 0.0 },
            max_key: pg.max_key,
        },
    };
    record.insert("pairs".into(), pairs.into());
    record.insert("seconds".into(), seconds.into());
    record.insert("warmup_seconds".into(), plan.warmup.as_secs().into());
    record.insert("cache_state".into(), "warm".into());
    record.insert("pair_order".into(), bench::order(pairs).into());
    // What both sides run under. The injected delay is not part of it.
    let config = json!({
        "benchmark": args.benchmark,
        "profile": profile,
        "pairs": pairs,
        "seconds": seconds,
        "warmup_seconds": plan.warmup.as_secs(),
        "server": pg.server.version,
        "settings": pg.server.settings,
        "side_by_side": args.beside.is_some(),
    });
    // The second server must be the same as the first, on cores of its own.
    let second = match args.beside {
        Some(port) => {
            let server = bench::Server::connect_at(&args.database, Some(port)).await?;
            let other = bench::Pg::new(server).await?;
            if (&other.server.version, &other.server.settings, other.max_key)
                != (&pg.server.version, &pg.server.settings, pg.max_key)
            {
                let why = "the two servers differ in version, settings or table";
                return Err(Fail::Usage(why.into()));
            }
            Some(other)
        }
        None => None,
    };
    let mut cores = None;
    if let Some(other) = &second {
        cores = Some((pg.server.cores().await, other.server.cores().await));
        if !cores.as_ref().is_some_and(separate) {
            why.push(NOT_PINNED.into());
        }
        record.insert("cores".into(), json!(cores));
    }
    let config_file = dir.join("config.json");
    fs::write(&config_file, format!("{config:#}\n"))?;
    if args.shortened() {
        why.push("shortened run".into());
    }
    let program = record::sha256(&std::env::current_exe()?)?;
    let mut session = record::Session::start(
        dir,
        json!({
            "format": record::FORMAT,
            "run_id": record["run_id"],
            "session_id": record["run_id"],
            "side": "a",
            "step": STEP,
            "benchmark": args.benchmark,
            "budget_rows": record["budget_rows"],
            "profile": args.profile,
            "host": {"type": args.host, "kernel": pg.server.kernel},
            "build": {"sha": record["versions"]["git_sha"], "sha256": program},
            "baseline": null,
            "config_sha256": record::sha256(&config_file)?,
            "fixture_seed": bench::SEED,
            "cache_state": "warm",
            "started_unix_ms": record["started_unix_ms"],
            "ended_unix_ms": null,
            "state": "failed",
            "pair_order": bench::order(pairs),
            "pairs": [],
            "raw_samples": [],
            "failures": {},
            "censored": 0,
            "scheduled": 0,
            "not_evidence": why,
            "cpu_seconds": null,
            "peak_memory_bytes": null,
            "log_bytes": null,
            "disk_bytes": null,
            "network_bytes": null,
            "price_usd_per_hour": null,
            "step_change": null,
            "cumulative_change": null,
            "margin_over_rival": null,
            "interval": null,
            "verdict": null,
            "reviewer": null,
        }),
    )?;
    let mut sides = Vec::new();
    let clock = trial::Monotonic(Instant::now());
    let raw = dir.join("raw");
    let mut ended = |side, pair, file: &str, summary: Option<stats::Side>| {
        session.trial(side, pair, file, summary.as_ref())?;
        sides.extend(summary);
        Ok(())
    };
    let done = match args.beside {
        Some(port) => {
            let connect = async |server: usize| {
                let other = (server == 1).then_some(port);
                bench::Pg::new(bench::Server::connect_at(&args.database, other).await?).await
            };
            bench::beside(&clock, &connect, &plan, &raw, &mut ended)
        }
        None => bench::paired(&clock, pg, &plan, &raw, &mut ended).await,
    };
    // The pinning must have held until the end. The last line and run.json say so too.
    if let Some(other) = &second {
        let now = (pg.server.cores().await, other.server.cores().await);
        let held = cores.as_ref() == Some(&now) && separate(&now);
        if !held {
            session.not_evidence(NOT_PINNED);
        }
        if other.server.cpu_missed {
            session.not_evidence(CPU_MISSED);
        }
        let mut found = Vec::new();
        if !held || !cores.as_ref().is_some_and(separate) {
            found.push(NOT_PINNED);
        }
        if other.server.cpu_missed {
            found.push(CPU_MISSED);
        }
        record.insert("not_evidence".into(), json!(found));
    }
    session.finish(done.is_ok(), unix_ms())?;
    let millis = |d: Duration| d.as_secs_f64() * 1000.0;
    record.insert(
        "record_write_ms".into(),
        json!(millis(session.longest_write)),
    );
    record.insert(
        "record_digest_ms".into(),
        json!(millis(session.longest_digest)),
    );
    record.insert("sides".into(), json!(sides));
    done?;
    let metrics = stats::metrics(&sides, bench::SEED);
    record.insert("metrics".into(), json!(metrics));
    Ok(stats::judge(
        &sides,
        &metrics,
        injected,
        args.shortened(),
        args.beside.is_some(),
    ))
}

fn failed(fail: Fail) -> (u8, &'static str, String) {
    match fail {
        Fail::Usage(why) => (2, "usage", why),
        Fail::Unfinished(why) => (4, "unfinished", why),
    }
}

fn exit(status: Status) -> (u8, &'static str) {
    match status {
        Status::Match => (0, "match"),
        Status::Mismatch => (1, "mismatch"),
        Status::Inconclusive => (3, "inconclusive"),
    }
}

fn compare(args: &[String]) -> Result<(u8, Value), Fail> {
    if args.is_empty() || !args.len().is_multiple_of(2) {
        return Err(Fail::Usage(
            "compare takes the two record files of each session".into(),
        ));
    }
    let sessions: Vec<_> = args
        .chunks(2)
        .map(|pair| (Path::new(&pair[0]), Path::new(&pair[1])))
        .collect();
    let done = record::compare(&sessions)?;
    let (code, status) = exit(done.status);
    let verdict = match done.status {
        Status::Match => "no_difference",
        Status::Mismatch => "difference",
        Status::Inconclusive => "inconclusive",
    };
    let line = json!({
        "tool": TOOL,
        "status": status,
        "verdict": verdict,
        "metrics": done.metrics,
    });
    Ok((code, line))
}

/// Exit code and the last line of output.
async fn execute(args: &[String]) -> Result<(u8, Value), Fail> {
    if let [command, rest @ ..] = args
        && command == "compare"
    {
        return compare(rest);
    }
    let args = parse(args)?;
    let pins = fs::read_to_string("versions.toml")
        .map_err(|_| Fail::Usage("run from the repository root".into()))?;
    let wrong_row_only = args.inject == Some(Inject::WrongRow);
    let paired = args.benchmark == "BM-00" && !wrong_row_only;
    let load = if paired {
        let file = format!("bench/profiles/{}.json", args.profile);
        let text =
            fs::read_to_string(&file).map_err(|_| Fail::Usage(format!("{file} is missing")))?;
        Some(profile(&text, &args.profile)?)
    } else {
        None
    };
    // Connect before anything is written, so a missing server leaves no run behind.
    let (mut pg, mut server) = (None, None);
    if wrong_row_only {
        // It times nothing, so it only asks the server for its facts.
        let first = std::env::var("PGDATABASE").unwrap_or_else(|_| "postgres".into());
        server = Some(bench::Server::connect(&first).await?);
    } else if paired {
        let connected = bench::Server::connect(&args.database).await?;
        pg = Some(bench::Pg::new(connected).await?);
    }

    let run_id = format!("{}-{}", unix_ms(), std::process::id());
    // Only paired runs write run records. The other checks stay with the step that added them.
    let step = if paired { STEP } else { "S000" };
    let dir: PathBuf = ["bench", "results", step, &run_id].iter().collect();
    let raw = dir.join("raw");
    fs::create_dir_all(&raw)?;

    let budgets: &[&str] = match (args.benchmark.as_str(), args.inject) {
        // Not BM-00.a: that budget is for sides that run in turn.
        ("BM-00", None) if args.beside.is_some() => &[stats::BESIDE],
        ("BM-00", None) => &["BM-00.a"],
        ("BM-00", Some(_)) => &["BM-00.b"],
        _ => &[],
    };
    let versions = json!({
        "harness": env!("CARGO_PKG_VERSION"),
        "git_sha": ask("git", &["rev-parse", "HEAD"]),
        // Untracked files count. The records of earlier runs do not.
        "git_changes": ask(
            "git",
            &["status", "--porcelain", "--untracked-files=all", "--", ".", ":(exclude)bench/results"],
        )
        .map(|s| !s.is_empty()),
        "client_kernel": ask("uname", &["-srm"]),
    });
    let mut record = Map::new();
    record.insert("format".into(), TOOL.into());
    record.insert("run_id".into(), run_id.into());
    record.insert("benchmark".into(), args.benchmark.clone().into());
    record.insert("budget_rows".into(), json!(budgets));
    record.insert("profile".into(), args.profile.clone().into());
    record.insert("host".into(), args.host.clone().into());
    record.insert("versions".into(), versions);
    record.insert("fixture_seed".into(), bench::SEED.into());
    record.insert("started_unix_ms".into(), json!(unix_ms()));

    let mut done = match (pg.as_mut(), &load) {
        (Some(pg), Some(load)) => {
            let pinned = pinned_server(&pins);
            let why = not_evidence(
                cfg!(debug_assertions),
                &pg.server.version,
                &pg.server.settings,
                pinned,
                pg.server.cpu_missed,
            );
            timed(&args, load, why, pg, &dir, &mut record).await
        }
        _ if wrong_row_only => wrong_row(Path::new("."), &dir, &mut record),
        _ => fixture_load(&args, &raw, &mut record),
    };
    // fixture-load has no connection of its own, so ask the loaded database.
    if args.benchmark == "fixture-load" && done.is_ok() {
        match bench::Server::connect(&args.database).await {
            Ok(connected) => server = Some(connected),
            Err(fail) => done = Err(fail),
        }
    }
    if let Some(facts) = pg.as_ref().map(|p| &p.server).or(server.as_ref()) {
        let mut why = not_evidence(
            cfg!(debug_assertions),
            &facts.version,
            &facts.settings,
            pinned_server(&pins),
            // Only BM-00 measures CPU time.
            args.benchmark == "BM-00" && facts.cpu_missed,
        );
        // Reasons the run found itself.
        if let Some(found) = record.get("not_evidence").and_then(Value::as_array) {
            why.extend(found.iter().filter_map(Value::as_str).map(str::to_string));
        }
        record.insert("server".into(), facts.version.clone().into());
        record.insert("server_kernel".into(), json!(facts.kernel));
        record.insert("settings".into(), json!(facts.settings));
        record.insert("not_evidence".into(), json!(why));
        done = done.map(|j| gate(j, &why));
    }

    let (code, status, detected, note) = match done {
        Ok(j) => {
            let (code, status) = exit(j.status);
            (code, status, j.detected, j.note)
        }
        Err(fail) => {
            let (code, status, why) = failed(fail);
            (code, status, vec![], why)
        }
    };
    let line = json!({
        "tool": TOOL,
        "benchmark": args.benchmark,
        "status": status,
        "detected": detected,
        "shortened": args.shortened(),
        "note": note,
        "run_dir": dir,
    });
    for key in ["status", "detected", "shortened", "note"] {
        record.insert(key.into(), line[key].clone());
    }
    record.insert("ended_unix_ms".into(), json!(unix_ms()));
    let record = format!("{:#}\n", Value::Object(record));
    fs::write(dir.join("run.json"), record)?;
    Ok((code, line))
}

/// Writes that cannot panic, because the panic hook uses them too.
fn last_line(line: &Value) {
    let _ = writeln!(std::io::stdout(), "{line}");
}

fn main() -> ExitCode {
    // A panic is an unexpected error like any other: no verdict, exit 4.
    std::panic::set_hook(Box::new(|info| {
        let _ = writeln!(std::io::stderr(), "tynbase-bench: {info}");
        last_line(&json!({"tool": TOOL, "status": "unfinished"}));
        std::process::exit(4);
    }));
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let done = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(Fail::from)
        .and_then(|r| r.block_on(execute(&args)));
    let (code, line) = done.unwrap_or_else(|fail| {
        let (code, status, why) = failed(fail);
        (code, json!({"tool": TOOL, "status": status, "note": why}))
    });
    if let Some(note) = line["note"].as_str().filter(|n| !n.is_empty()) {
        let _ = writeln!(std::io::stderr(), "tynbase-bench: {note}");
    }
    if code == 2 {
        let _ = writeln!(std::io::stderr(), "{USAGE}");
    }
    last_line(&line);
    ExitCode::from(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(text: &str) -> Result<Args, Fail> {
        parse(&text.split(' ').map(str::to_string).collect::<Vec<_>>())
    }

    #[test]
    fn the_p0_load_gives_enough_commits() -> Result<(), Fail> {
        let p0 = profile(include_str!("../../../bench/profiles/P0.json"), "P0")?;
        assert!(u64::from(p0.rate_per_second) * SECONDS >= 100_000);
        // A detection run still needs the 10,000 samples of a p99.
        assert!(u64::from(p0.rate_per_second) * DETECT_SECONDS >= 10_000);
        assert!(profile("{}", "P0").is_err());
        Ok(())
    }

    #[test]
    fn arguments() {
        let good = "run BM-00 --profile P0 --host h1 --database tyn_b";
        assert!(args(good).is_ok_and(|a| !a.shortened()));
        assert!(args(&format!("{good} --seconds 1")).is_ok_and(|a| a.shortened()));
        assert!(args(&format!("{good} --pairs 30 --inject delay:0.10")).is_ok());
        for bad in [
            "run BM-99 --profile P0 --host h1 --database tyn_b",
            "run BM-00 --profile P1 --host h1 --database tyn_b",
            "run BM-00 --profile P0 --host h/1 --database tyn_b",
            "run BM-00 --profile P0 --host h1 --database postgres",
            "run BM-00 --profile P0 --host h1 --database tyn_B",
            "run BM-00 --profile P0 --host h1",
            "run fixture-load --profile P0 --host h1 --database tyn_b --inject wrong-row",
        ] {
            assert!(matches!(args(bad), Err(Fail::Usage(_))), "{bad}");
        }
        for bad in [
            "--pairs 1",
            "--pairs 121",
            "--seconds 0",
            "--inject delay:0.2",
            "--x 1",
            "--host h2",
        ] {
            assert!(args(&format!("{good} {bad}")).is_err(), "{bad}");
        }
    }

    #[test]
    fn side_by_side_takes_thirty_pairs_on_separate_cores() {
        let plain = "run BM-00 --profile P0 --host h1 --database tyn_b --beside 5433";
        assert!(args(plain).is_ok_and(|a| !a.shortened() && a.full_pairs() == 30));
        assert!(args(&format!("{plain} --pairs 29")).is_ok_and(|a| a.shortened()));
        assert!(args(&format!("{plain} --inject delay:0.10")).is_err());
        let set = |cpus: &[i32]| Some(cpus.iter().copied().collect());
        assert!(separate(&(set(&[0, 2]), set(&[1, 3]))));
        assert!(!separate(&(set(&[0, 1]), set(&[1, 2]))));
        assert!(!separate(&(set(&[0]), None)));
    }

    #[test]
    fn no_pass_from_a_debug_build_another_server_or_fsync_off() {
        let pinned = pinned_server(include_str!("../../../versions.toml"));
        assert_eq!(pinned, Some("18.7"));
        let fsync = |v: &str| vec![("fsync".to_string(), v.to_string())];
        let pass = || Judgement {
            status: Status::Match,
            detected: vec![],
            note: String::new(),
        };
        let good = "18.7 (Ubuntu 18.7-1.pgdg24.04+5)";
        let ok = gate(
            pass(),
            &not_evidence(false, good, &fsync("on"), pinned, false),
        );
        assert_eq!(ok.status, Status::Match);
        for (debug, server, setting, cpu_missed) in [
            (true, good, "on", false),
            (false, "17.12 (Homebrew)", "on", false),
            (false, "18.70", "on", false),
            (false, good, "off", false),
            (false, good, "on", true),
        ] {
            let why = not_evidence(debug, server, &fsync(setting), pinned, cpu_missed);
            let gated = gate(pass(), &why);
            assert_eq!(gated.status, Status::Inconclusive, "{server} {setting}");
            assert!(!gated.note.is_empty());
        }
    }

    #[test]
    fn full_and_shortened_timing() {
        let plain = "run BM-00 --profile P0 --host h1 --database tyn_b";
        let delay = format!("{plain} --inject delay:0.10");
        for (text, timing, shortened) in [
            (plain.to_string(), (300, 60), false),
            (format!("{plain} --seconds 30"), (30, 30), true),
            (delay.clone(), (30, 60), false),
            (format!("{delay} --seconds 30"), (30, 60), false),
            (format!("{delay} --seconds 29"), (29, 29), true),
            (format!("{delay} --pairs 9"), (30, 60), true),
        ] {
            let got = args(&text).map(|a| (a.timing(), a.shortened()));
            assert!(
                matches!(got, Ok(g) if g == (timing, shortened)),
                "{text}: {got:?}"
            );
        }
    }

    /// Runs `wrong_row` against a stand-in checker that prints `line` and exits with `code`.
    fn stub(name: &str, untampered: i32, line: &str, code: i32) -> Result<Judgement, Fail> {
        let root = std::env::temp_dir().join(format!("tyn-stub-{}-{name}", std::process::id()));
        fs::create_dir_all(root.join("tools/oracle"))?;
        fs::write(
            root.join("tools/oracle/check.py"),
            format!(
                "import pathlib, sys\n\
                 if sys.argv[1:] == ['k01']:\n \
                 print('{{\"status\": \"{}\"}}')\n \
                 sys.exit({untampered})\n\
                 assert sys.argv[1:3] == ['k01', '--tamper']\n\
                 assert 'id = 8' in pathlib.Path(sys.argv[3]).read_text()\n\
                 print('{line}')\n\
                 sys.exit({code})\n",
                if untampered == 0 { "match" } else { "mismatch" }
            ),
        )?;
        let done = wrong_row(&root, &root, &mut Map::new());
        fs::remove_dir_all(&root)?;
        done
    }

    #[test]
    fn wrong_row_with_a_stub_checker() -> Result<(), Fail> {
        let found = r#"{"status": "mismatch", "detected": ["wrong_row"]}"#;
        assert_eq!(stub("found", 0, found, 1)?.detected, ["wrong_row"]);
        let missed = stub("missed", 0, r#"{"status": "match"}"#, 0)?;
        assert!(missed.status == Status::Mismatch && missed.detected.is_empty());
        // Exit code and status must agree.
        assert!(matches!(stub("odd", 0, found, 0), Err(Fail::Unfinished(_))));
        assert!(matches!(stub("died", 0, "", 1), Err(Fail::Unfinished(_))));
        // A case that already fails is never tampered with.
        assert!(matches!(
            stub("baseline", 1, found, 1),
            Err(Fail::Unfinished(_))
        ));
        Ok(())
    }
}
