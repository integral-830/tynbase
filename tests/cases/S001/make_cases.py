"""Writes the synthetic record pairs and their expected results.

The expected results follow docs/testing.md, "Run records and comparison".
They are worked out here, not taken from the output of the command.
Run after a change: python3 tests/cases/S001/make_cases.py
"""

import json
import math
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent

VALUES = {
    "commit_p50_us": 1000.0,
    "commit_p95_us": 2000.0,
    "commit_p99_us": 4000.0,
    "commit_mean_us": 1200.0,
    "cpu_us_per_commit": 300.0,
    "log_bytes_per_commit": 250.0,
}
# Metrics that have a half-width limit. Numbers are expected for these.
JUDGED = ("commit_p99_us", "commit_mean_us", "commit_p50_us", "cpu_us_per_commit")

CRITICAL_10 = 2.93
EXIT = {"match": 0, "mismatch": 1, "usage": 2, "inconclusive": 3}


def record(side, pairs, ratio, jitter):
    """One side. For side b each time is A times ratio times exp(+-jitter).

    A dict as ratio sets it per metric, and the metrics not named stay equal.
    """
    entries = []
    for n in range(1, pairs + 1):
        # Both sides of a pair share a drift, so only pairing gives a narrow interval.
        drift = 1 + 0.02 * (n % 5)
        metrics = {}
        for name, value in VALUES.items():
            factor = 1.0
            if side == "b" and not name.startswith("log_"):
                if not isinstance(ratio, dict):
                    factor = ratio * math.exp(jitter if n % 2 else -jitter)
                elif name in ratio:
                    factor = ratio[name] * math.exp(jitter if n % 2 else -jitter)
            metrics[name] = round(value * drift * factor, 9)
        entries.append({"pair": n, "metrics": metrics})
    return {
        "format": "tyn-run/1",
        "run_id": f"synthetic-{side}",
        "session_id": "synthetic-session",
        "side": side,
        "step": "S001",
        "benchmark": "BM-00",
        "budget_rows": ["BM-00.a"],
        "profile": "P0",
        "host": {"type": "synthetic", "kernel": "6.8.0"},
        "build": {"sha": "0" * 40, "sha256": "1" * 64},
        "baseline": None,
        "config_sha256": "2" * 64,
        "fixture_seed": 20260926,
        "cache_state": "warm",
        "started_unix_ms": 1000,
        "ended_unix_ms": 2000,
        "state": "finished",
        "pair_order": [("AB", "BA")[i % 2] for i in range(pairs)],
        "pairs": entries,
        "raw_samples": [{"file": f"raw/{side}.csv", "sha256": "3" * 64}],
        "failures": {},
        "censored": 0,
        "scheduled": 100000,
        "not_evidence": [],
        "cpu_seconds": 1.0,
        "peak_memory_bytes": 1048576,
        "log_bytes": 4096,
        "disk_bytes": 8192,
        "network_bytes": 0,
        "price_usd_per_hour": None,
        "step_change": None,
        "cumulative_change": None,
        "margin_over_rival": None,
        "interval": None,
        "verdict": None,
        "reviewer": None,
    }


def t_interval(a, b, name, critical):
    """t interval on the log of each pair ratio, as ratios minus one."""
    other = {p["pair"]: p["metrics"][name] for p in b["pairs"]}
    logs = [math.log(other[p["pair"]] / p["metrics"][name]) for p in a["pairs"]]
    mean = statistics.fmean(logs)
    half = critical * statistics.stdev(logs) / math.sqrt(len(logs))
    low, high = math.expm1(mean - half), math.expm1(mean + half)
    numbers = {
        "estimate": math.expm1(mean),
        "low": low,
        "high": high,
        "half_width": (high - low) / 2,
    }
    # Rounded so that the files do not differ between maths libraries.
    return {key: round(value, 10) for key, value in numbers.items()}


def pair(pairs=10, ratio=1.0, jitter=0.0):
    return record("a", pairs, ratio, jitter), record("b", pairs, ratio, jitter)


def per_metric(p99, others):
    return dict.fromkeys(JUDGED, others) | {"commit_p99_us": p99}


# Estimate beyond the limit, interval clear of zero but not wholly beyond the limit.
STRADDLE_ABOVE = per_metric(1.031, 1.0105)
STRADDLE_BELOW = per_metric(0.969, 0.9895)


def cases():
    """name -> (record a, record b, verdict or None, status, with numbers)"""
    out = {}

    def add(name, records, verdict, status, numbers=False):
        out[name] = (*records, verdict, status, numbers)

    def usage(name, change):
        a, b = pair()
        change(a, b)
        add(name, (a, b), None, "usage")

    add("identical_10", pair(10), "no_difference", "match", True)
    add("identical_30", pair(30), "no_difference", "match")
    add("slower_10", pair(10, 1.10, 0.002), "difference", "mismatch", True)
    add("slower_30", pair(30, 1.10, 0.002), "difference", "mismatch")
    add("faster_10", pair(10, 0.90, 0.002), "difference", "mismatch")
    add("noisy_10", pair(10, 1.0, 0.08), "inconclusive", "inconclusive", True)
    add("too_few_pairs", pair(5), "inconclusive", "inconclusive")

    a, b = pair()
    b["state"] = "failed"
    b["failures"] = {"interrupted": 1}
    add("failed_record", (a, b), "inconclusive", "inconclusive")

    a, b = pair()
    for entry in b["pairs"]:
        entry["metrics"]["commit_mean_us"] = None
    add("missing_metric", (a, b), "inconclusive", "inconclusive")

    a, b = pair()
    for entry in a["pairs"] + b["pairs"]:
        entry["metrics"]["commit_p99_us"] = None
    add("p99_null", (a, b), "inconclusive", "inconclusive")

    add("straddle_above", pair(10, STRADDLE_ABOVE, 0.002), "inconclusive", "inconclusive", True)
    add("straddle_below", pair(10, STRADDLE_BELOW, 0.002), "inconclusive", "inconclusive", True)
    # Holds zero and is narrow enough, but its upper end is past the limit.
    add("holds_zero_past_limit", pair(10, {"commit_mean_us": 1.009}, 0.0097),
        "inconclusive", "inconclusive", True)
    add("one_metric_slower", pair(10, {"commit_p99_us": 1.10}, 0.002), "difference", "mismatch")

    def changed(name, verdict, status, change, **shape):
        a, b = pair(**shape)
        change(a, b)
        add(name, (a, b), verdict, status)

    def inconclusive(name, change, **shape):
        changed(name, "inconclusive", "inconclusive", change, **shape)

    slow = {"ratio": 1.10, "jitter": 0.002}
    inconclusive("not_evidence_identical", lambda a, b: a.update(not_evidence=["shortened run"]))
    inconclusive("not_evidence_slower", lambda a, b: b.update(not_evidence=["shortened run"]), **slow)
    inconclusive("skipped_heavy_slower", lambda a, b: b.update(censored=5000), **slow)
    inconclusive("censored_over_limit", lambda a, b: b.update(censored=101))
    inconclusive("censored_no_schedule", lambda a, b: b.update(censored=1, scheduled=None))
    changed("censored_at_limit", "no_difference", "match", lambda a, b: b.update(censored=100))
    changed("no_schedule_no_censored", "no_difference", "match",
            lambda a, b: [r.update(scheduled=None) for r in (a, b)])
    inconclusive("zero_metric", lambda a, b: b["pairs"][0]["metrics"].update(commit_mean_us=0.0))
    inconclusive("negative_metric",
                 lambda a, b: a["pairs"][0]["metrics"].update(commit_mean_us=-1.0))

    # An interrupted session keeps the whole planned order.
    def interrupted(a, b):
        for r in (a, b):
            r["state"] = "failed"
            del r["pairs"][7:]

    inconclusive("failed_partial_order", interrupted)

    usage("missing_not_evidence", lambda a, b: b.pop("not_evidence"))
    usage("missing_scheduled", lambda a, b: b.pop("scheduled"))
    usage("different_step", lambda a, b: b.update(step="S002"))
    usage("different_budget_rows", lambda a, b: b.update(budget_rows=["BM-00.b"]))
    usage("different_cache_state", lambda a, b: b.update(cache_state="cold"))
    usage("different_pair_order", lambda a, b: b.update(pair_order=b["pair_order"][::-1]))
    usage("short_pair_order", lambda a, b: [r["pair_order"].pop() for r in (a, b)])
    usage("missing_field", lambda a, b: b.pop("cache_state"))
    usage("unknown_format", lambda a, b: b.update(format="tyn-run/2"))
    usage("wrong_type", lambda a, b: b.update(censored="0"))
    usage("different_session", lambda a, b: b.update(session_id="other-session"))
    usage("different_benchmark", lambda a, b: b.update(benchmark="fixture-load"))
    usage("different_profile", lambda a, b: b.update(profile="P1"))
    usage("different_host", lambda a, b: b["host"].update(kernel="6.9.0"))
    usage("different_config", lambda a, b: b.update(config_sha256="4" * 64))
    usage("different_seed", lambda a, b: b.update(fixture_seed=1))
    usage("duplicate_pair", lambda a, b: b["pairs"][9].update(pair=9))
    usage("missing_pair", lambda a, b: b["pairs"].pop(6))
    usage("same_side_twice", lambda a, b: b.update(side="a"))
    return out


def files():
    """Relative path -> text of every generated file."""
    out = {}
    for name, (a, b, verdict, status, numbers) in cases().items():
        expected = {"verdict": verdict, "status": status, "exit": EXIT[status]}
        if numbers:
            expected["metrics"] = {m: t_interval(a, b, m, CRITICAL_10) for m in JUDGED}
        for file, value in (("record-a", a), ("record-b", b), ("expected", expected)):
            out[f"{name}/{file}.json"] = json.dumps(value, indent=1) + "\n"
    return out


if __name__ == "__main__":
    for path, text in files().items():
        (HERE / path).parent.mkdir(exist_ok=True)
        (HERE / path).write_text(text)
