//! Side summaries, the interval rule of the run protocol and the BM-00 judgement.

use serde::Serialize;

use crate::trial::{Rng, Sample};

/// A p99 from fewer samples is not reported.
const MIN_P99_SAMPLES: usize = 10_000;
/// A shorter A/A side is not evidence for a limit. A detection run is judged on
/// what it finds, and its 30 seconds do not reach this.
pub const MIN_COMMITS: usize = 100_000;
/// The reason a record gets for a shorter side. In a detection record it only
/// keeps `compare` from answering `no_difference`.
pub const FEW_COMMITS: &str = "a run has fewer than 100000 commits";
/// The budget row of a session with both servers at once. Only mean commit time
/// and CPU per commit may be read from it: never p99 or disk effects.
pub const BESIDE: &str = "side-by-side";
/// Student t critical values for 2 to 9 pairs, two-sided, at the confidence that
/// 2.93 standard errors have with 10 pairs (alpha 0.016757).
const SMALL_T: [f64; 8] = [37.98, 7.63, 4.85, 3.95, 3.53, 3.28, 3.12, 3.01];

pub const LATENCY: [&str; 3] = ["commit_p99", "commit_mean", "commit_median"];
pub const CPU: &str = "cpu_per_commit";
const ALL: [&str; 4] = [LATENCY[0], LATENCY[1], LATENCY[2], CPU];
const BESIDE_DECIDES: [&str; 2] = [LATENCY[1], CPU];

#[derive(Debug, Clone, Serialize)]
pub struct Side {
    pub pair: usize,
    pub side: char,
    pub commits: usize,
    pub mean_ns: Option<f64>,
    pub median_ns: Option<f64>,
    pub p95_ns: Option<f64>,
    pub p99_ns: Option<f64>,
    pub cpu_ns_per_commit: Option<f64>,
    pub log_bytes_per_commit: Option<f64>,
    pub skipped: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Metric {
    pub name: &'static str,
    pub limit: f64,
    /// Interval of the ratio B / A.
    pub ratio_low: f64,
    pub ratio_high: f64,
    pub half_width: f64,
}

impl Metric {
    fn verdict(&self) -> Status {
        aa_verdict(self.ratio_low, self.ratio_high, self.limit)
    }

    fn slower_b(&self) -> bool {
        self.ratio_low > 1.0 + self.limit
    }
}

/// A/A comparisons need both equivalence within the limit and an interval containing no change.
pub fn aa_verdict(low: f64, high: f64, limit: f64) -> Status {
    if low > 1.0 + limit || high < 1.0 - limit {
        Status::Mismatch
    } else if (1.0 - limit..=1.0).contains(&low) && (1.0..=1.0 + limit).contains(&high) {
        Status::Match
    } else {
        Status::Inconclusive
    }
}

pub fn summarize(
    pair: usize,
    side: char,
    samples: &[Sample],
    skipped: u64,
    cpu_ns: Option<u64>,
    log_bytes: Option<u64>,
) -> Side {
    let mut times: Vec<u64> = samples.iter().map(Sample::commit_ns).collect();
    times.sort_unstable();
    let n = times.len();
    // Nearest rank.
    let rank = |percent: usize| {
        (n * percent)
            .div_ceil(100)
            .checked_sub(1)
            .and_then(|i| times.get(i))
            .map(|&t| t as f64)
    };
    Side {
        pair,
        side,
        commits: n,
        mean_ns: (n > 0).then(|| times.iter().sum::<u64>() as f64 / n as f64),
        median_ns: rank(50),
        p95_ns: rank(95),
        p99_ns: rank(99).filter(|_| n >= MIN_P99_SAMPLES),
        cpu_ns_per_commit: cpu_ns.filter(|_| n > 0).map(|c| c as f64 / n as f64),
        log_bytes_per_commit: log_bytes.filter(|_| n > 0).map(|b| b as f64 / n as f64),
        skipped,
    }
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

fn interval(logs: &[f64], seed: u64) -> Option<(f64, f64)> {
    estimate(logs, seed).map(|(_, low, high)| (low, high))
}

/// Means of 10,000 resamples of the pairs.
fn resampled_means(values: &[f64], seed: u64) -> Vec<f64> {
    let n = values.len();
    let mut rng = Rng(seed);
    (0..10_000)
        .map(|_| {
            let picked = (0..n).map(|_| values[(rng.next() % n as u64) as usize]);
            picked.sum::<f64>() / n as f64
        })
        .collect()
}

/// Estimate, low and high of the mean of one value per pair, as `compare` states
/// them. Below 30 pairs the t interval of `interval`. From 30 on, the standard
/// error of a paired bootstrap times 2.54, or 2.43 from 120 pairs.
pub fn estimate(values: &[f64], seed: u64) -> Option<(f64, f64, f64)> {
    let n = values.len();
    if n < 2 {
        return None;
    }
    let centre = mean(values);
    if n < 30 {
        let squares = values.iter().map(|x| (x - centre).powi(2)).sum::<f64>();
        let critical = SMALL_T.get(n - 2).copied().unwrap_or(2.93);
        let half = critical * (squares / (n - 1) as f64 / n as f64).sqrt();
        return Some((centre, centre - half, centre + half));
    }
    let means = resampled_means(values, seed);
    let middle = mean(&means);
    let squares = means.iter().map(|m| (m - middle).powi(2)).sum::<f64>();
    let half = if n < 120 { 2.54 } else { 2.43 } * (squares / (means.len() - 1) as f64).sqrt();
    Some((centre, centre - half, centre + half))
}

/// `estimate` of the paired differences B - A in original units, for the effect
/// rows BM-02.b and BM-02.d. No command uses it yet.
#[cfg_attr(not(test), allow(dead_code))]
pub fn difference(pairs: &[(f64, f64)], seed: u64) -> Option<(f64, f64, f64)> {
    let each: Vec<f64> = pairs.iter().map(|(a, b)| b - a).collect();
    estimate(&each, seed)
}

/// One metric per measure that every pair has on both sides.
pub fn metrics(sides: &[Side], seed: u64) -> Vec<Metric> {
    type Get = fn(&Side) -> Option<f64>;
    let measures: [(&'static str, f64, Get); 4] = [
        (LATENCY[0], 0.03, |s| s.p99_ns),
        (LATENCY[1], 0.01, |s| s.mean_ns),
        (LATENCY[2], 0.01, |s| s.median_ns),
        (CPU, 0.01, |s| s.cpu_ns_per_commit),
    ];
    measures
        .into_iter()
        .filter_map(|(name, limit, get)| {
            let value = |pair: usize, side: char| {
                sides
                    .iter()
                    .find(|s| s.pair == pair && s.side == side)
                    .and_then(get)
                    .filter(|v| *v > 0.0)
            };
            let logs = sides
                .iter()
                .filter(|s| s.side == 'A')
                .map(|s| Some((value(s.pair, 'B')? / value(s.pair, 'A')?).ln()))
                .collect::<Option<Vec<f64>>>()?;
            let (low, high) = interval(&logs, seed)?;
            Some(Metric {
                name,
                limit,
                ratio_low: low.exp(),
                ratio_high: high.exp(),
                half_width: (high.exp() - low.exp()) / 2.0,
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Status {
    Match,
    Mismatch,
    Inconclusive,
}

#[derive(Debug)]
pub struct Judgement {
    pub status: Status,
    pub detected: Vec<&'static str>,
    pub note: String,
}

/// More than 0.1% of the planned requests were not sent, so the timings leave
/// out the worst ones. With no planned count, one skipped request is too many.
pub fn saturated(censored: u64, scheduled: Option<u64>) -> bool {
    censored.saturating_mul(1000) > scheduled.unwrap_or(0)
}

/// BM-00.a without an injected delay, BM-00.b with it. `short` says why the run
/// cannot be evidence because of its options, if it cannot. A side-by-side run
/// is judged on mean commit time and CPU per commit only.
pub fn judge(
    sides: &[Side],
    metrics: &[Metric],
    injected: bool,
    short: bool,
    beside: bool,
) -> Judgement {
    let (watched, measured): (&[&str], &[&str]) = if beside {
        (&BESIDE_DECIDES, &BESIDE_DECIDES)
    } else if injected {
        (&LATENCY, &ALL)
    } else {
        (&ALL, &ALL)
    };
    let result = |status, detected, note: String| Judgement {
        status,
        detected,
        note,
    };
    let overloaded = ['A', 'B'].iter().any(|side| {
        let of = || sides.iter().filter(|s| s.side == *side);
        let skipped = of().map(|s| s.skipped).sum::<u64>();
        let sent = of().map(|s| s.commits as u64).sum::<u64>();
        saturated(skipped, Some(sent + skipped))
    });
    // Neither a found delay nor a missed one can be told from such a run.
    if overloaded {
        let note = "more than 0.1% of the requests were skipped";
        return result(Status::Inconclusive, vec![], note.into());
    }
    let latency = || metrics.iter().filter(|m| watched.contains(&m.name));
    let found = if injected {
        latency().any(Metric::slower_b)
    } else {
        // A shortened A/A run is too thin to call a difference a delay.
        !short && latency().any(|m| m.verdict() == Status::Mismatch)
    };
    if found {
        let note = if short {
            "shortened run, never evidence for a limit"
        } else {
            ""
        };
        return result(Status::Mismatch, vec!["delay"], note.into());
    }
    if short {
        let note = "shortened run, never a pass for a limit";
        return result(Status::Inconclusive, vec![], note.into());
    }
    if !injected && sides.iter().any(|s| s.commits < MIN_COMMITS) {
        let note = "a run has fewer than 100000 commits";
        return result(Status::Inconclusive, vec![], note.into());
    }
    if injected {
        let note = "injected delay not detected";
        return result(Status::Mismatch, vec![], note.into());
    }
    let open: Vec<&str> = measured
        .iter()
        .filter(|name| {
            !metrics
                .iter()
                .any(|m| m.name == **name && m.verdict() == Status::Match)
        })
        .copied()
        .collect();
    if open.is_empty() {
        result(Status::Match, vec![], String::new())
    } else {
        let width_only = open.iter().all(|name| {
            metrics.iter().any(|m| {
                m.name == *name
                    && m.half_width > m.limit
                    && m.ratio_low <= 1.0
                    && m.ratio_high >= 1.0
            })
        });
        let why = if width_only {
            "half-width over the limit"
        } else {
            "interval does not establish equivalence"
        };
        let note = format!("{why}: {open:?}");
        result(Status::Inconclusive, vec![], note)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn side(pair: usize, side: char, value: f64) -> Side {
        Side {
            pair,
            side,
            commits: MIN_COMMITS,
            mean_ns: Some(value),
            median_ns: Some(value),
            p95_ns: Some(value),
            p99_ns: Some(value),
            cpu_ns_per_commit: Some(value),
            log_bytes_per_commit: Some(value),
            skipped: 0,
        }
    }

    fn sides(b: impl Fn(usize) -> f64) -> Vec<Side> {
        (0..10)
            .flat_map(|p| [side(p, 'A', 1000.0), side(p, 'B', b(p))])
            .collect()
    }

    fn judged(sides: &[Side], injected: bool) -> Judgement {
        judge(sides, &metrics(sides, 1), injected, false, false)
    }

    #[test]
    fn t_interval_critical_values() -> Result<(), &'static str> {
        // Alternating 1 and 3 around a mean near 2.
        for (n, critical) in [(2, 37.98), (3, 7.63), (9, 3.01), (10, 2.93), (29, 2.93)] {
            let logs: Vec<f64> = (0..n).map(|i| f64::from(1 + 2 * (i % 2))).collect();
            let m = mean(&logs);
            let squares = logs.iter().map(|x| (x - m).powi(2)).sum::<f64>();
            let half = critical * (squares / f64::from(n - 1) / f64::from(n)).sqrt();
            let (low, high) = interval(&logs, 0).ok_or("no interval")?;
            assert!(
                (low - (m - half)).abs() < 1e-12 && (high - (m + half)).abs() < 1e-12,
                "{n}"
            );
        }
        assert!(interval(&[1.0], 0).is_none());
        Ok(())
    }

    #[test]
    fn bootstrap_from_30_pairs() -> Result<(), &'static str> {
        let logs: Vec<f64> = (0..30).map(|i| f64::from(i % 3) - 1.0).collect();
        let (low, high) = interval(&logs, 1).ok_or("no interval")?;
        assert!(low < 0.0 && high > 0.0 && high - low < 1.0);
        let (_, comparison_low, comparison_high) = estimate(&logs, 1).ok_or("no comparison")?;
        assert_eq!((low, high), (comparison_low, comparison_high));
        Ok(())
    }

    #[test]
    fn standard_errors_from_30_pairs() -> Result<(), &'static str> {
        let values: Vec<f64> = (0..120).map(|i| f64::from(i % 3) - 1.0).collect();
        for (n, critical) in [(30, 2.54), (120, 2.43)] {
            let (centre, low, high) = estimate(&values[..n], 1).ok_or("no interval")?;
            // The standard error of the mean of -1, 0 and 1, within bootstrap noise.
            let expected = critical * (2.0 / 3.0 / n as f64).sqrt();
            assert!(centre.abs() < 1e-12 && (high - centre - (centre - low)).abs() < 1e-12);
            assert!(
                (high / expected - 1.0).abs() < 0.03,
                "{n}: {high} {expected}"
            );
            assert_eq!(estimate(&values[..n], 1), Some((centre, low, high)));
        }
        Ok(())
    }

    #[test]
    fn differences_stay_in_original_units() -> Result<(), &'static str> {
        let pairs: Vec<(f64, f64)> = (1..=10).map(|p| (1000.0, 1100.0 + f64::from(p))).collect();
        let (centre, low, high) = difference(&pairs, 1).ok_or("no interval")?;
        // The differences are 101 to 110: variance 55 / 6, ten pairs, 2.93.
        let half = 2.93 * (55.0_f64 / 6.0 / 10.0).sqrt();
        assert!((centre - 105.5).abs() < 1e-9);
        assert!((high - 105.5 - half).abs() < 1e-9 && (105.5 - low - half).abs() < 1e-9);
        assert_eq!(difference(&pairs[..1], 1), None);
        Ok(())
    }

    #[test]
    fn outcomes() {
        assert_eq!(judged(&sides(|_| 1000.0), false).status, Status::Match);
        let biased = sides(|_| 1005.0);
        assert_eq!(judged(&biased, false).status, Status::Inconclusive);
        // Noise wider than the limit, centred on no difference.
        let noisy = sides(|p| if p % 2 == 0 { 1100.0 } else { 909.0 });
        let j = judged(&noisy, false);
        assert_eq!(
            (j.status, j.detected),
            (Status::Inconclusive, Vec::<&str>::new())
        );
        // A biased A/A run is a finding in either direction.
        assert_eq!(judged(&sides(|_| 900.0), false).detected, ["delay"]);
        // A missed injection is not a pass and names nothing.
        let missed = judged(&sides(|_| 1000.0), true);
        assert_eq!(
            (missed.status, missed.detected),
            (Status::Mismatch, Vec::<&str>::new())
        );
    }

    #[test]
    fn a_saturated_run_says_nothing_about_a_delay() {
        // Side B sends 1,000,000 requests, so 0.1% is just over 1000 skipped.
        for (skipped, status) in [(1001, Status::Match), (1002, Status::Inconclusive)] {
            let mut s = sides(|_| 1000.0);
            s[1].skipped = skipped;
            assert_eq!(judged(&s, false).status, status, "{skipped}");
        }
        let mut slow = sides(|_| 2000.0);
        slow[1].skipped = 100_000;
        for injected in [false, true] {
            let j = judged(&slow, injected);
            assert_eq!(
                (j.status, j.detected),
                (Status::Inconclusive, Vec::<&str>::new())
            );
        }
        assert!(!saturated(1, Some(1000)) && saturated(2, Some(1000)));
        assert!(!saturated(0, None) && saturated(1, None));
    }

    #[test]
    fn a_short_a_a_run_never_reports_delay() {
        let biased = sides(|_| 2000.0);
        let j = judge(&biased, &metrics(&biased, 1), false, true, false);
        assert_eq!(
            (j.status, j.detected),
            (Status::Inconclusive, Vec::<&str>::new())
        );
    }

    #[test]
    fn a_detection_run_needs_no_minimum_of_commits() {
        let thin = |b: f64| {
            let mut s = sides(|_| b);
            s.iter_mut().for_each(|side| side.commits = 30_000);
            s
        };
        assert_eq!(judged(&thin(1100.0), true).detected, ["delay"]);
        let missed = judged(&thin(1000.0), true);
        assert_eq!(
            (missed.status, missed.detected),
            (Status::Mismatch, Vec::<&str>::new())
        );
    }

    #[test]
    fn too_few_commits_or_missing_cpu_is_no_pass() {
        let mut s = sides(|_| 1000.0);
        s[0].commits = MIN_COMMITS - 1;
        assert_eq!(judged(&s, false).status, Status::Inconclusive);
        let mut s = sides(|_| 1000.0);
        s[0].cpu_ns_per_commit = None;
        assert_eq!(judged(&s, false).status, Status::Inconclusive);
    }
}
