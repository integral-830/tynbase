//! Run records, `tyn-run/1`, and `tynbase-bench compare`. See docs/testing.md.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::Fail;
use crate::bench::SEED;
use crate::stats::{self, Side, Status};

pub const FORMAT: &str = "tyn-run/1";

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Name {
    A,
    B,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum State {
    Finished,
    Failed,
}

/// Which side of a pair ran first.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
enum Order {
    AB,
    BA,
}

// Serde reads a missing `Option` as null. `deserialize_with` makes it refuse,
// because a record must hold every field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Host {
    r#type: String,
    #[serde(deserialize_with = "Option::deserialize")]
    kernel: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Program {
    #[serde(deserialize_with = "Option::deserialize")]
    sha: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    sha256: Option<String>,
}

/// Here an absent metric is read as null: both mean it is missing.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Metrics {
    commit_p50_us: Option<f64>,
    commit_p95_us: Option<f64>,
    commit_p99_us: Option<f64>,
    commit_mean_us: Option<f64>,
    cpu_us_per_commit: Option<f64>,
    log_bytes_per_commit: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Trial {
    pair: usize,
    metrics: Metrics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RawFile {
    file: String,
    sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Record {
    format: String,
    run_id: String,
    session_id: String,
    side: Name,
    step: String,
    benchmark: String,
    budget_rows: Vec<String>,
    profile: String,
    host: Host,
    #[serde(deserialize_with = "Option::deserialize")]
    build: Option<Program>,
    #[serde(deserialize_with = "Option::deserialize")]
    baseline: Option<Program>,
    config_sha256: String,
    fixture_seed: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    cache_state: Option<String>,
    started_unix_ms: u64,
    #[serde(deserialize_with = "Option::deserialize")]
    ended_unix_ms: Option<u64>,
    state: State,
    pair_order: Vec<Order>,
    pairs: Vec<Trial>,
    raw_samples: Vec<RawFile>,
    failures: BTreeMap<String, u64>,
    censored: u64,
    /// Requests planned in the timed runs.
    #[serde(deserialize_with = "Option::deserialize")]
    scheduled: Option<u64>,
    /// Why this run can never pass or fail a limit.
    not_evidence: Vec<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    cpu_seconds: Option<f64>,
    #[serde(deserialize_with = "Option::deserialize")]
    peak_memory_bytes: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    log_bytes: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    disk_bytes: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    network_bytes: Option<u64>,
    #[serde(deserialize_with = "Option::deserialize")]
    price_usd_per_hour: Option<f64>,
    #[serde(deserialize_with = "Option::deserialize")]
    step_change: Option<f64>,
    #[serde(deserialize_with = "Option::deserialize")]
    cumulative_change: Option<f64>,
    #[serde(deserialize_with = "Option::deserialize")]
    margin_over_rival: Option<f64>,
    #[serde(deserialize_with = "Option::deserialize")]
    interval: Option<Value>,
    #[serde(deserialize_with = "Option::deserialize")]
    verdict: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    reviewer: Option<String>,
}

/// Digest of a file, from Python's hashlib.
pub fn sha256(path: &Path) -> Result<String, Fail> {
    let code =
        "import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())";
    let done = Command::new("python3")
        .args(["-I", "-c", code])
        .arg(path)
        .output()?;
    let text = String::from_utf8_lossy(&done.stdout).trim().to_string();
    if !done.status.success() || text.len() != 64 {
        let why = format!("no digest of {}", path.display());
        return Err(Fail::Unfinished(why));
    }
    Ok(text)
}

/// The two records of one paired session. They are on disk from the start and
/// say `failed` until the session finishes, so an interrupted run leaves them.
pub struct Session {
    dir: PathBuf,
    records: [Record; 2],
    /// The longest time one run added for writing the records, and apart from it
    /// for the digest of its raw samples. Both are outside the timed section.
    pub longest_write: Duration,
    pub longest_digest: Duration,
}

impl Session {
    /// `fields` is the record both sides start from.
    pub fn start(dir: &Path, fields: Value) -> Result<Session, Fail> {
        let mut a: Record =
            serde_json::from_value(fields).map_err(|e| Fail::Unfinished(e.to_string()))?;
        let mut b = a.clone();
        a.run_id = format!("{}-a", a.session_id);
        b.run_id = format!("{}-b", b.session_id);
        b.side = Name::B;
        let mut session = Session {
            dir: dir.to_path_buf(),
            records: [a, b],
            longest_write: Duration::ZERO,
            longest_digest: Duration::ZERO,
        };
        session.write()?;
        Ok(session)
    }

    /// One side of one pair ended. `done` is `None` if it failed.
    pub fn trial(
        &mut self,
        side: char,
        pair: usize,
        file: &str,
        done: Option<&Side>,
    ) -> Result<(), Fail> {
        let [a, b] = &mut self.records;
        let record = if side == 'A' { a } else { b };
        let samples = self.dir.join(file);
        if samples.is_file() {
            let started = Instant::now();
            let sha256 = sha256(&samples)?;
            self.longest_digest = self.longest_digest.max(started.elapsed());
            record.raw_samples.push(RawFile {
                file: file.into(),
                sha256,
            });
        }
        let Some(done) = done else {
            *record.failures.entry("unfinished".into()).or_default() += 1;
            return self.write();
        };
        let us = |ns: Option<f64>| ns.map(|ns| ns / 1000.0);
        // A total is known only if every trial so far could be measured.
        let first = record.pairs.is_empty();
        let commits = done.commits as f64;
        record.cpu_seconds = done
            .cpu_ns_per_commit
            .zip(record.cpu_seconds.or(first.then_some(0.0)))
            .map(|(per, sum)| sum + per * commits / 1e9);
        record.log_bytes = done
            .log_bytes_per_commit
            .zip(record.log_bytes.or(first.then_some(0)))
            .map(|(per, sum)| sum + (per * commits).round() as u64);
        record.pairs.push(Trial {
            pair,
            metrics: Metrics {
                commit_p50_us: us(done.median_ns),
                commit_p95_us: us(done.p95_ns),
                commit_p99_us: us(done.p99_ns),
                commit_mean_us: us(done.mean_ns),
                cpu_us_per_commit: us(done.cpu_ns_per_commit),
                log_bytes_per_commit: done.log_bytes_per_commit,
            },
        });
        *record.failures.entry("skipped".into()).or_default() += done.skipped;
        record.censored += done.skipped;
        record.scheduled = record
            .scheduled
            .map(|n| n + done.commits as u64 + done.skipped);
        if done.commits < stats::MIN_COMMITS {
            add(record, stats::FEW_COMMITS);
        }
        self.write()
    }

    /// A reason against the whole session. `finish` writes it.
    pub fn not_evidence(&mut self, why: &str) {
        for record in &mut self.records {
            add(record, why);
        }
    }

    pub fn finish(&mut self, finished: bool, ended_unix_ms: u128) -> Result<(), Fail> {
        for record in &mut self.records {
            record.state = if finished {
                State::Finished
            } else {
                State::Failed
            };
            record.ended_unix_ms = u64::try_from(ended_unix_ms).ok();
        }
        self.write()
    }

    fn write(&mut self) -> Result<(), Fail> {
        let started = Instant::now();
        for (name, record) in ["record-a.json", "record-b.json"].iter().zip(&self.records) {
            let text = serde_json::to_string_pretty(record)
                .map_err(|e| Fail::Unfinished(e.to_string()))?;
            // Renamed into place, so a killed run never leaves half a record.
            let part = self.dir.join(format!("{name}.part"));
            fs::write(&part, text + "\n")?;
            fs::rename(part, self.dir.join(name))?;
        }
        self.longest_write = self.longest_write.max(started.elapsed());
        Ok(())
    }
}

fn add(record: &mut Record, why: &str) {
    if !record.not_evidence.iter().any(|w| w == why) {
        record.not_evidence.push(why.into());
    }
}

fn read(path: &Path) -> Result<Record, Fail> {
    let refuse = |why: String| Fail::Usage(format!("{}: {why}", path.display()));
    let text = fs::read_to_string(path).map_err(|e| refuse(e.to_string()))?;
    let record: Record = serde_json::from_str(&text).map_err(|e| refuse(e.to_string()))?;
    if record.format != FORMAT {
        return Err(refuse(format!("unknown format {}", record.format)));
    }
    if numbers(&record).len() != record.pairs.len() {
        return Err(refuse("a pair number appears twice".into()));
    }
    Ok(record)
}

fn numbers(record: &Record) -> BTreeSet<usize> {
    record.pairs.iter().map(|t| t.pair).collect()
}

fn read_for_comparison(path: &Path) -> Result<Record, Fail> {
    let record = read(path)?;
    if record.state == State::Failed {
        return Ok(record);
    }
    let refuse = |why: &str| Fail::Usage(format!("{}: {why}", path.display()));
    if record.raw_samples.len() != record.pairs.len() {
        return Err(refuse(
            "a finished record needs one raw sample file per pair",
        ));
    }
    let files: BTreeMap<_, _> = record
        .raw_samples
        .iter()
        .map(|sample| (sample.file.as_str(), &sample.sha256))
        .collect();
    let dir = path.with_file_name("raw");
    if !dir.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return Err(refuse(
            "the raw sample directory is missing or is not a directory",
        ));
    }
    let side = if record.side == Name::A { 'A' } else { 'B' };
    for trial in &record.pairs {
        let name = format!("pair-{:03}-{side}.csv", trial.pair);
        let relative = format!("raw/{name}");
        let Some(want) = files.get(relative.as_str()) else {
            return Err(refuse(&format!("no recorded digest for {relative}")));
        };
        let sample = dir.join(name);
        if !sample.symlink_metadata().is_ok_and(|m| m.is_file()) || sha256(&sample)? != **want {
            return Err(refuse(&format!("missing or changed raw sample {relative}")));
        }
    }
    Ok(record)
}

pub struct Comparison {
    pub status: Status,
    pub metrics: Map<String, Value>,
}

/// Name, the half-width limit of a metric that decides, and the value.
type Measure = (&'static str, Option<f64>, fn(&Metrics) -> Option<f64>);

const MEASURES: [Measure; 6] = [
    ("commit_p99_us", Some(0.03), |m| m.commit_p99_us),
    ("commit_mean_us", Some(0.01), |m| m.commit_mean_us),
    ("commit_p50_us", Some(0.01), |m| m.commit_p50_us),
    ("cpu_us_per_commit", Some(0.01), |m| m.cpu_us_per_commit),
    ("commit_p95_us", None, |m| m.commit_p95_us),
    ("log_bytes_per_commit", None, |m| m.log_bytes_per_commit),
];

/// The separate schedules of the run protocol at the two selection steps.
fn schedule(record: &Record, pairs: usize) -> Result<(), Fail> {
    if !["S006", "S011"].contains(&record.step.as_str()) {
        return Ok(());
    }
    let seal = record.budget_rows.iter().any(|r| r == "BM-03.b");
    if record.benchmark == "BM-02" && pairs > 30 {
        let why = "at S006 and S011 a BM-02 load run has at most 30 pairs";
        return Err(Fail::Usage(why.into()));
    }
    if record.benchmark == "BM-03" && seal && pairs < 100 {
        let why = "the BM-03.b seal verdict is a p95 and needs at least 100 pairs";
        return Err(Fail::Usage(why.into()));
    }
    Ok(())
}

/// A is the reference and B the candidate. Several sessions of one
/// configuration are judged as one set of pairs, such as p99 over three groups.
pub fn compare(sessions: &[(&Path, &Path)]) -> Result<Comparison, Fail> {
    let records = sessions
        .iter()
        .map(|(a, b)| Ok((read_for_comparison(a)?, read_for_comparison(b)?)))
        .collect::<Result<Vec<_>, Fail>>()?;
    judge(&records)
}

/// Both records of one session belong together.
fn session(a: &Record, b: &Record) -> Result<(), Fail> {
    let usage = |why: &str| Fail::Usage(why.into());
    if (a.side, b.side) != (Name::A, Name::B) {
        return Err(usage("give the record of side a, then the one of side b"));
    }
    if (&a.session_id, &a.benchmark, &a.profile, &a.host)
        != (&b.session_id, &b.benchmark, &b.profile, &b.host)
        || (&a.config_sha256, a.fixture_seed) != (&b.config_sha256, b.fixture_seed)
        || (&a.step, &a.budget_rows, &a.cache_state, &a.pair_order)
            != (&b.step, &b.budget_rows, &b.cache_state, &b.pair_order)
    {
        return Err(usage(
            "the records are not from one session and configuration",
        ));
    }
    let short_order =
        |r: &Record| r.state == State::Finished && r.pair_order.len() != r.pairs.len();
    if short_order(a) || short_order(b) {
        return Err(usage(
            "a finished record needs one pair_order entry per pair",
        ));
    }
    Ok(())
}

fn judge(sessions: &[(Record, Record)]) -> Result<Comparison, Fail> {
    let usage = |why: &str| Fail::Usage(why.into());
    let mut done = Comparison {
        status: Status::Inconclusive,
        metrics: Map::new(),
    };
    let Some((first, _)) = sessions.first() else {
        return Err(usage("no records"));
    };
    let mut seen = BTreeSet::new();
    for (a, b) in sessions {
        session(a, b)?;
        if (&a.benchmark, &a.profile, &a.host, &a.step)
            != (&first.benchmark, &first.profile, &first.host, &first.step)
            || (&a.config_sha256, a.fixture_seed) != (&first.config_sha256, first.fixture_seed)
            || (&a.budget_rows, &a.cache_state) != (&first.budget_rows, &first.cache_state)
            || (&a.build, &b.build) != (&sessions[0].0.build, &sessions[0].1.build)
        {
            return Err(usage("the sessions are not of one build and configuration"));
        }
        if !seen.insert(&a.session_id) {
            return Err(usage("a session is given twice"));
        }
    }
    // Checked before the pair numbers: an interrupted run can end inside a pair.
    let failed = |r: &Record| r.state == State::Failed;
    if sessions.iter().any(|(a, b)| failed(a) || failed(b)) {
        return Ok(done);
    }
    let mut pairs: Vec<(Metrics, Metrics)> = Vec::new();
    for (a, b) in sessions {
        if numbers(a) != numbers(b) {
            return Err(usage("the records do not hold the same pairs"));
        }
        let by_pair = |r: &Record| -> BTreeMap<usize, Metrics> {
            r.pairs
                .iter()
                .map(|t| (t.pair, t.metrics.clone()))
                .collect()
        };
        pairs.extend(by_pair(a).into_values().zip(by_pair(b).into_values()));
    }
    schedule(first, pairs.len())?;

    let beside = first.budget_rows.iter().any(|r| r == stats::BESIDE);
    let detection = first.budget_rows.iter().any(|r| r == "BM-00.b");
    let (mut same, mut different, mut missing) = (true, false, false);
    for (name, limit, get) in MEASURES {
        if beside && !["commit_mean_us", "cpu_us_per_commit"].contains(&name) {
            continue;
        }
        let logs: Option<Vec<f64>> = pairs
            .iter()
            .map(|(a, b)| {
                let (a, b) = (get(a)?, get(b)?);
                // A ratio that overflows or vanishes has no finite logarithm.
                let log = (b / a).ln();
                (a > 0.0 && b > 0.0 && a.is_finite() && log.is_finite()).then_some(log)
            })
            .collect();
        let Some((estimate, low, high)) = logs.and_then(|logs| stats::estimate(&logs, SEED)) else {
            missing |= limit.is_some();
            continue;
        };
        if let Some(limit) = limit {
            let verdict = stats::aa_verdict(low.exp(), high.exp(), limit);
            same &= verdict == Status::Match;
            different |= if detection {
                name != "cpu_us_per_commit" && low.exp() > 1.0 + limit
            } else {
                verdict == Status::Mismatch
            };
        }
        let (estimate, low, high) = (estimate.exp_m1(), low.exp_m1(), high.exp_m1());
        let half_width = (high - low) / 2.0;
        done.metrics.insert(
            name.into(),
            json!({"estimate": estimate, "low": low, "high": high, "half_width": half_width}),
        );
    }
    // Too few pairs, a missing metric, a run that is no evidence or one that
    // skipped too much decides nothing, whatever the numbers. Too few commits in
    // a detection run still let a difference show, but never `no_difference`.
    let records = || sessions.iter().flat_map(|(a, b)| [a, b]);
    let thin = |why: &String| why == stats::FEW_COMMITS;
    let void = records().any(|r| {
        r.not_evidence.iter().any(|w| !(detection && thin(w)))
            || stats::saturated(r.censored, r.scheduled)
    });
    if pairs.len() >= 10 && !missing && !void {
        if different {
            done.status = Status::Mismatch;
        } else if same && !records().any(|r| r.not_evidence.iter().any(thin)) {
            done.status = Status::Match;
        }
    }
    Ok(done)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records of a session in which every metric of A is 1000 and of B `b(pair)`.
    fn sides(b: impl Fn(usize) -> f64, pairs: usize) -> [Value; 2] {
        let order: Vec<&str> = (0..pairs).map(|i| ["AB", "BA"][i % 2]).collect();
        ["a", "b"].map(|side| {
            let trials: Vec<Value> = (1..=pairs)
                .map(|p| {
                    let v = if side == "a" { 1000.0 } else { b(p) };
                    json!({"pair": p, "metrics": {
                        "commit_p50_us": v, "commit_p95_us": v, "commit_p99_us": v,
                        "commit_mean_us": v, "cpu_us_per_commit": v, "log_bytes_per_commit": v,
                    }})
                })
                .collect();
            json!({
                "format": FORMAT, "run_id": side, "session_id": "s", "side": side,
                "step": "S001", "benchmark": "BM-00", "budget_rows": ["BM-00.a"], "profile": "P0",
                "host": {"type": "h", "kernel": null}, "build": null, "baseline": null,
                "config_sha256": "c", "fixture_seed": 1, "cache_state": "warm",
                "started_unix_ms": 1, "ended_unix_ms": 2, "state": "finished",
                "pair_order": order, "pairs": trials, "raw_samples": [], "failures": {},
                "censored": 0, "scheduled": 1000, "not_evidence": [], "cpu_seconds": null, "peak_memory_bytes": null, "log_bytes": null,
                "disk_bytes": null, "network_bytes": null, "price_usd_per_hour": null,
                "step_change": null, "cumulative_change": null, "margin_over_rival": null,
                "interval": null, "verdict": null, "reviewer": null,
            })
        })
    }

    fn judged(records: &[Value; 2]) -> Result<Comparison, Fail> {
        let read = |v: &Value| {
            serde_json::from_value::<Record>(v.clone()).map_err(|e| Fail::Usage(e.to_string()))
        };
        judge(&[(read(&records[0])?, read(&records[1])?)])
    }

    fn status(records: &[Value; 2]) -> Option<Status> {
        judged(records).ok().map(|c| c.status)
    }

    fn set(records: &mut [Value; 2], field: &str, value: Value) {
        for record in records {
            record[field] = value.clone();
        }
    }

    #[test]
    fn verdicts_on_known_differences() -> Result<(), Fail> {
        assert_eq!(status(&sides(|_| 1000.0, 10)), Some(Status::Match));
        let slower = judged(&sides(|_| 1100.0, 10))?;
        assert_eq!(slower.status, Status::Mismatch);
        let p99 = slower.metrics["commit_p99_us"]["estimate"].as_f64();
        assert!(p99.is_some_and(|e| (e - 0.1).abs() < 1e-9), "{p99:?}");
        assert_eq!(status(&sides(|_| 900.0, 30)), Some(Status::Mismatch));
        // Fewer than 10 pairs decide nothing, in either direction.
        assert_eq!(status(&sides(|_| 1000.0, 9)), Some(Status::Inconclusive));
        assert_eq!(status(&sides(|_| 2000.0, 9)), Some(Status::Inconclusive));
        // An interval that leaves zero but not the whole limit is neither.
        let near = sides(|p| if p % 2 == 0 { 1005.0 } else { 1025.0 }, 10);
        assert_eq!(status(&near), Some(Status::Inconclusive));

        // Narrow and around zero, but reaching past the 1% limit.
        let lopsided = sides(|p| if p % 2 == 0 { 1019.5 } else { 999.7 }, 10);
        let found = judged(&lopsided)?;
        let mean = &found.metrics["commit_mean_us"];
        assert!(mean["low"].as_f64().is_some_and(|l| l < 0.0));
        assert!(mean["high"].as_f64().is_some_and(|h| h > 0.01));
        assert!(mean["half_width"].as_f64().is_some_and(|w| w < 0.01));
        assert_eq!(found.status, Status::Inconclusive);

        // No evidence, or too many skipped requests, on either side.
        for side in 0..2 {
            for (field, value) in [
                ("not_evidence", json!(["fsync is not on"])),
                ("censored", json!(2)),
            ] {
                let mut void = sides(|_| 2000.0, 10);
                void[side][field] = value;
                assert_eq!(status(&void), Some(Status::Inconclusive), "{field}");
            }
        }
        let mut few = sides(|_| 2000.0, 10);
        few[1]["censored"] = 1.into();
        assert_eq!(status(&few), Some(Status::Mismatch));
        few[1]["scheduled"] = Value::Null;
        assert_eq!(status(&few), Some(Status::Inconclusive));

        // Zero, negative and ratios out of range are missing metrics.
        for (a, b) in [
            (1000.0, 0.0),
            (-1.0, -1.0),
            (1e-308, 1e308),
            (1e308, 1e-308),
        ] {
            let mut bad = sides(|_| 1000.0, 10);
            bad[0]["pairs"][0]["metrics"]["commit_mean_us"] = a.into();
            bad[1]["pairs"][0]["metrics"]["commit_mean_us"] = b.into();
            let found = judged(&bad)?;
            assert_eq!(found.status, Status::Inconclusive, "{a} {b}");
            assert!(!found.metrics.contains_key("commit_mean_us"), "{a} {b}");
        }

        // A real difference under the limit is neither.
        assert_eq!(status(&sides(|_| 1005.0, 10)), Some(Status::Inconclusive));
        let noisy = sides(|p| if p % 2 == 0 { 1100.0 } else { 909.0 }, 10);
        assert_eq!(status(&noisy), Some(Status::Inconclusive));

        // p95 and log bytes are reported and decide nothing.
        let mut reported = sides(|_| 1000.0, 10);
        for trial in 0..10 {
            reported[1]["pairs"][trial]["metrics"]["commit_p95_us"] = 2000.into();
            reported[1]["pairs"][trial]["metrics"]["log_bytes_per_commit"] = Value::Null;
        }
        let found = judged(&reported)?;
        assert_eq!(found.status, Status::Match);
        assert!(found.metrics.contains_key("commit_p95_us"));
        assert!(!found.metrics.contains_key("log_bytes_per_commit"));

        // A missing deciding metric, null or absent.
        for absent in [false, true] {
            let mut missing = sides(|_| 2000.0, 10);
            let metrics = &mut missing[1]["pairs"][0]["metrics"];
            if absent {
                metrics
                    .as_object_mut()
                    .map(|m| m.remove("cpu_us_per_commit"));
            } else {
                metrics["cpu_us_per_commit"] = Value::Null;
            }
            assert_eq!(status(&missing), Some(Status::Inconclusive));
        }

        // An interrupted run, even one that stopped inside a pair.
        let mut failed = sides(|_| 2000.0, 10);
        failed[1]["state"] = "failed".into();
        failed[1]["pairs"] = json!([]);
        assert_eq!(status(&failed), Some(Status::Inconclusive));
        Ok(())
    }

    #[test]
    fn separate_schedules_at_the_selection_steps() {
        let of = |step: &str, benchmark: &str, row: &str, pairs| {
            let mut records = sides(|_| 1000.0, pairs);
            set(&mut records, "step", step.into());
            set(&mut records, "benchmark", benchmark.into());
            set(&mut records, "budget_rows", json!([row]));
            status(&records)
        };
        for step in ["S006", "S011"] {
            assert_eq!(of(step, "BM-02", "BM-02.e", 120), None);
            assert_eq!(of(step, "BM-02", "BM-02.e", 30), Some(Status::Match));
            assert_eq!(of(step, "BM-03", "BM-03.b", 30), None);
            assert_eq!(of(step, "BM-03", "BM-03.b", 100), Some(Status::Match));
        }
        assert_eq!(of("S018", "BM-02", "BM-02.e", 120), Some(Status::Match));
    }

    #[test]
    fn records_that_are_refused() {
        let refused = |change: &dyn Fn(&mut [Value; 2])| {
            let mut records = sides(|_| 1000.0, 10);
            change(&mut records);
            matches!(judged(&records), Err(Fail::Usage(_)))
        };
        let others = [
            ("session_id", json!("x")),
            ("benchmark", json!("x")),
            ("profile", json!("x")),
            ("host", json!({"type": "x", "kernel": null})),
            ("config_sha256", json!("x")),
            ("fixture_seed", json!(2)),
            // Wrong types.
            ("censored", json!("0")),
            ("not_evidence", json!(null)),
            ("scheduled", json!("1000")),
            // Both sides must agree.
            ("step", json!("S002")),
            ("budget_rows", json!(["BM-00.b"])),
            ("cache_state", json!(null)),
            (
                "pair_order",
                json!(["BA", "AB", "BA", "AB", "BA", "AB", "BA", "AB", "BA", "AB"]),
            ),
            ("pair_order", json!(["AA"])),
            ("failures", json!([])),
        ];
        for (field, other) in others {
            assert!(refused(&|r| r[1][field] = other.clone()), "{field}");
        }
        assert!(refused(&|r| r.swap(0, 1)));
        assert!(refused(&|r| set(r, "pair_order", json!(["AB"]))));
        assert!(refused(&|r| r[1]["pairs"][0]["pair"] = 11.into()));
        // Every field must be there, also those that may be null.
        let fields: Vec<String> = sides(|_| 1.0, 1)[0]
            .as_object()
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();
        assert_eq!(fields.len(), 36);
        for field in fields {
            let gone = |r: &mut [Value; 2]| {
                r[1].as_object_mut().map(|o| o.remove(&field));
            };
            assert!(refused(&gone), "{field}");
        }
    }

    #[test]
    fn a_file_with_a_repeated_pair_or_another_format_is_refused() -> Result<(), Fail> {
        let path = std::env::temp_dir().join(format!("tyn-record-{}.json", std::process::id()));
        let good = sides(|_| 1.0, 2)[0].clone();
        fs::write(&path, good.to_string())?;
        assert!(read(&path).is_ok());
        let twice = json!([good["pairs"][0], good["pairs"][0]]);
        for (field, value) in [("format", json!("tyn-run/2")), ("pairs", twice)] {
            let mut bad = good.clone();
            bad[field] = value;
            fs::write(&path, bad.to_string())?;
            assert!(matches!(read(&path), Err(Fail::Usage(_))), "{field}");
        }
        fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn a_detection_record_with_few_commits_never_shows_no_difference() {
        let few = |records: &mut [Value; 2]| {
            set(records, "budget_rows", json!(["BM-00.b"]));
            set(records, "not_evidence", json!([stats::FEW_COMMITS]));
        };
        let mut same = sides(|_| 1000.0, 10);
        few(&mut same);
        assert_eq!(status(&same), Some(Status::Inconclusive));
        let mut slower = sides(|_| 1100.0, 10);
        few(&mut slower);
        assert_eq!(status(&slower), Some(Status::Mismatch));
        // Outside a detection run it decides nothing, as before.
        set(&mut slower, "budget_rows", json!(["BM-00.a"]));
        assert_eq!(status(&slower), Some(Status::Inconclusive));
    }

    #[test]
    fn sessions_are_pooled_only_if_they_are_distinct_and_alike() -> Result<(), Fail> {
        let group = |id: &str| -> Result<(Record, Record), Fail> {
            let mut records = sides(|_| 1000.0, 10);
            set(&mut records, "session_id", id.into());
            let read = |v: &Value| {
                serde_json::from_value::<Record>(v.clone()).map_err(|e| Fail::Usage(e.to_string()))
            };
            Ok((read(&records[0])?, read(&records[1])?))
        };
        let mut three = vec![group("1")?, group("2")?, group("3")?];
        assert_eq!(judge(&three)?.status, Status::Match);
        assert!(judge(&[group("1")?, group("1")?]).is_err());
        three[2].0.state = State::Failed;
        assert_eq!(judge(&three)?.status, Status::Inconclusive);
        three[2].0.config_sha256 = "d".into();
        three[2].1.config_sha256 = "d".into();
        assert!(judge(&three).is_err());
        Ok(())
    }

    #[test]
    fn side_by_side_records_give_only_mean_and_cpu() -> Result<(), Fail> {
        let mut records = sides(|_| 1000.0, 10);
        set(&mut records, "budget_rows", json!([stats::BESIDE]));
        let done = judged(&records)?;
        assert_eq!(done.status, Status::Match);
        assert_eq!(
            done.metrics.keys().collect::<Vec<_>>(),
            ["commit_mean_us", "cpu_us_per_commit"]
        );
        Ok(())
    }

    #[test]
    fn compare_refuses_missing_or_changed_finished_samples() -> Result<(), Fail> {
        let dir = std::env::temp_dir().join(format!("tyn-compare-samples-{}", std::process::id()));
        fs::create_dir_all(dir.join("raw"))?;
        let paths = [dir.join("record-a.json"), dir.join("record-b.json")];
        let mut records = sides(|_| 1000.0, 2);
        for (index, side) in ['A', 'B'].into_iter().enumerate() {
            let mut raw = Vec::new();
            for pair in 1..=2 {
                let name = format!("raw/pair-{pair:03}-{side}.csv");
                fs::write(dir.join(&name), "abc")?;
                raw.push(json!({"file": name, "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}));
            }
            records[index]["raw_samples"] = raw.into();
            fs::write(&paths[index], records[index].to_string())?;
        }
        let compare = || compare(&[(&paths[0], &paths[1])]);
        assert!(compare().is_ok());
        let first = dir.join("raw/pair-001-A.csv");
        fs::remove_file(&first)?;
        let rejects_missing = compare().is_err();
        fs::write(first, "changed")?;
        let rejects_changed = compare().is_err();
        fs::remove_dir_all(dir)?;
        assert!(rejects_missing);
        assert!(rejects_changed);
        Ok(())
    }

    /// The writer stops during the second side, as a lost server would.
    #[test]
    fn an_interrupted_session_leaves_failed_records() -> Result<(), Fail> {
        let dir = std::env::temp_dir().join(format!("tyn-session-{}", std::process::id()));
        fs::create_dir_all(dir.join("raw"))?;
        fs::write(dir.join("raw/pair-001-A.csv"), "abc")?;
        let mut fields = sides(|_| 1.0, 0)[0].clone();
        fields["state"] = "failed".into();
        fields["scheduled"] = 1000.into();
        let mut session = Session::start(&dir, fields)?;
        let (a, b) = (dir.join("record-a.json"), dir.join("record-b.json"));
        // On disk before any trial ran.
        assert_eq!(read(&b)?.state, State::Failed);
        let side = stats::summarize(1, 'A', &[], 3, None, None);
        session.trial('A', 1, "raw/pair-001-A.csv", Some(&side))?;
        session.trial('B', 1, "raw/pair-001-B.csv", None)?;
        session.not_evidence("server CPU time cannot be read");
        session.not_evidence("server CPU time cannot be read");
        session.finish(false, 4)?;
        assert_eq!(compare(&[(&a, &b)])?.status, Status::Inconclusive);
        let (a, b) = (read(&a)?, read(&b)?);
        // The record carries the digest, and its time is counted apart from the write.
        assert!(session.longest_digest > Duration::ZERO);
        assert_eq!(
            a.raw_samples[0].sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!((a.pairs.len(), a.failures.get("skipped")), (1, Some(&3)));
        assert_eq!((a.censored, a.scheduled), (3, Some(1003)));
        assert_eq!(
            a.not_evidence,
            [
                "a run has fewer than 100000 commits",
                "server CPU time cannot be read"
            ]
        );
        assert_eq!(b.state, State::Failed);
        assert_eq!(b.failures.get("unfinished"), Some(&1));
        fs::remove_dir_all(dir)?;
        Ok(())
    }
}
