//! Side summaries, the interval rule of the run protocol and the BM-00 judgement.

use serde::Serialize;

use crate::trial::{Rng, Sample};

/// A p99 from fewer samples is not reported.
const MIN_P99_SAMPLES: usize = 10_000;
/// A shorter A/A side is not evidence for a limit. A detection run is judged on
/// what it finds, and its 30 seconds do not reach this.
const MIN_COMMITS: usize = 100_000;
/// Student t critical values for 2 to 9 pairs, two-sided, at the confidence that
/// 2.93 standard errors have with 10 pairs (alpha 0.016757).
const SMALL_T: [f64; 8] = [37.98, 7.63, 4.85, 3.95, 3.53, 3.28, 3.12, 3.01];

pub const LATENCY: [&str; 3] = ["commit_p99", "commit_mean", "commit_median"];
pub const CPU: &str = "cpu_per_commit";

#[derive(Debug, Clone, Serialize)]
pub struct Side {
    pub pair: usize,
    pub side: char,
    pub commits: usize,
    pub mean_ns: Option<f64>,
    pub median_ns: Option<f64>,
    pub p99_ns: Option<f64>,
    pub cpu_ns_per_commit: Option<f64>,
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
    /// The whole interval shows one side slower than the other by more than the limit.
    fn differs(&self) -> bool {
        self.ratio_low > 1.0 + self.limit || self.ratio_high < 1.0 / (1.0 + self.limit)
    }

    fn slower_b(&self) -> bool {
        self.ratio_low > 1.0 + self.limit
    }
}

pub fn summarize(pair: usize, side: char, samples: &[Sample], cpu_ns: Option<u64>) -> Side {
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
        p99_ns: rank(99).filter(|_| n >= MIN_P99_SAMPLES),
        cpu_ns_per_commit: cpu_ns.filter(|_| n > 0).map(|c| c as f64 / n as f64),
    }
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// Interval of the mean log ratio. Below 10 pairs a t interval for the degrees of
/// freedom at hand. From 10 to 29 pairs the value the protocol states for the
/// first look, 2.93 standard errors. From 30 pairs on a paired bootstrap, 10,000
/// resamples, at the level that matches 2.54 (30 pairs) or 2.43 (120 pairs).
pub fn interval(logs: &[f64], seed: u64) -> Option<(f64, f64)> {
    let n = logs.len();
    if n < 2 {
        return None;
    }
    if n < 30 {
        let m = mean(logs);
        let variance = logs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (n - 1) as f64;
        let critical = SMALL_T.get(n - 2).copied().unwrap_or(2.93);
        let half = critical * (variance / n as f64).sqrt();
        return Some((m - half, m + half));
    }
    let mut rng = Rng(seed);
    let mut means: Vec<f64> = (0..10_000)
        .map(|_| {
            let picked = (0..n).map(|_| logs[(rng.next() % n as u64) as usize]);
            picked.sum::<f64>() / n as f64
        })
        .collect();
    means.sort_unstable_by(f64::total_cmp);
    // One-sided tail of the normal distribution at 2.54 and 2.43, times 10,000.
    let tail = if n < 120 { 55 } else { 75 };
    Some((means[tail], means[means.len() - 1 - tail]))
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

/// BM-00.a without an injected delay, BM-00.b with it. `short` says why the run
/// cannot be evidence because of its options, if it cannot.
pub fn judge(sides: &[Side], metrics: &[Metric], injected: bool, short: bool) -> Judgement {
    let result = |status, detected, note: String| Judgement {
        status,
        detected,
        note,
    };
    let latency = || metrics.iter().filter(|m| LATENCY.contains(&m.name));
    let found = if injected {
        latency().any(Metric::slower_b)
    } else {
        // A shortened A/A run is too thin to call a difference a delay.
        !short && latency().any(Metric::differs)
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
    let open: Vec<&str> = LATENCY
        .iter()
        .chain([&CPU])
        .filter(|name| {
            !metrics
                .iter()
                .any(|m| m.name == **name && m.half_width <= m.limit)
        })
        .copied()
        .collect();
    if open.is_empty() {
        result(Status::Match, vec![], String::new())
    } else {
        let note = format!("half-width over the limit or not measured: {open:?}");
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
            p99_ns: Some(value),
            cpu_ns_per_commit: Some(value),
        }
    }

    fn sides(b: impl Fn(usize) -> f64) -> Vec<Side> {
        (0..10)
            .flat_map(|p| [side(p, 'A', 1000.0), side(p, 'B', b(p))])
            .collect()
    }

    fn judged(sides: &[Side], injected: bool) -> Judgement {
        judge(sides, &metrics(sides, 1), injected, false)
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
        assert_eq!(interval(&logs, 1), Some((low, high)));
        Ok(())
    }

    #[test]
    fn outcomes() {
        assert_eq!(judged(&sides(|_| 1000.0), false).status, Status::Match);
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
    fn a_short_a_a_run_never_reports_delay() {
        let biased = sides(|_| 2000.0);
        let j = judge(&biased, &metrics(&biased, 1), false, true);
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
