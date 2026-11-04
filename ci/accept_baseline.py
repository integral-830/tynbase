"""Check a sealed tyn-paired-timing/1 receipt from a separate paired run.

The record includes benchmark, profile, host, versions, run_id, status
"recorded", and candidate/baseline objects with sha and binary_sha256.
Its pairs are two-leg arrays in execution order on one monotonic clock.
Each leg has side ("candidate" or "baseline"), attempt, status, start_ns
and end_ns. Use the benchmark's own endpoints and reverse every second
pair's order. SHA256SUMS beside the record seals its bytes. The operator
designates the accepted reference SHA and binary digest separately.
"""

import hashlib
import json
import math
import random
import re
import statistics

STEP_LIMIT = 1.05
RESAMPLES = 10_000
RESAMPLE_SEED = 20260926
PENDING = "relative baseline"


def paired_durations(pairs, count):
    if len(pairs) != count:
        raise ValueError("incomplete paired timing run")
    seen = set()
    previous_end = -1
    durations = []
    order = None
    for index, legs in enumerate(pairs):
        sides = [leg["side"] for leg in legs]
        if len(sides) != 2 or set(sides) != {"baseline", "candidate"}:
            raise ValueError("pair must have one leg from each build")
        if index % 2 == 0:
            order = sides
        elif sides != order[::-1]:
            raise ValueError("pair order did not reverse")
        values = {}
        for leg in legs:
            attempt, start, end = (leg[name] for name in ("attempt", "start_ns", "end_ns"))
            if (leg["status"] != "match" or not isinstance(attempt, str) or not attempt or attempt in seen
                    or type(start) is not int or type(end) is not int or not 0 <= start < end < 2**64
                    or start < previous_end):
                raise ValueError("missing, censored, overlapping or repeated timing leg")
            seen.add(attempt)
            previous_end = end
            values[leg["side"]] = end - start
        durations.append((values["candidate"], values["baseline"]))
    return durations


def read_baseline(path, candidate, accepted_baseline):
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if f"{digest}  {path.name}" not in path.with_name("SHA256SUMS").read_text().splitlines():
        raise ValueError("baseline checksum does not match")
    baseline = json.loads(raw)
    if baseline["format"] != "tyn-paired-timing/1" or baseline["status"] != "recorded":
        raise ValueError("a complete paired timing receipt is needed")
    for name in ("host", "benchmark", "profile", "versions"):
        if not candidate.get(name) or baseline[name] != candidate[name]:
            raise ValueError(f"baseline {name} differs")
    build = baseline["candidate"]
    reference = baseline["baseline"]
    if (any(build[name] != candidate[name] for name in ("sha", "binary_sha256"))
            or not re.fullmatch(r"[0-9a-f]{40}", reference["sha"])
            or not re.fullmatch(r"[0-9a-f]{64}", reference["binary_sha256"])
            or not re.fullmatch(r"[0-9a-f]{32}", baseline["run_id"])
            or reference["sha"] == candidate["sha"]):
        raise ValueError("the paired receipt identifies different builds")
    if (reference["sha"], reference["binary_sha256"]) != tuple(accepted_baseline):
        raise ValueError("the paired receipt does not use the designated accepted reference build")
    provenance = {"sha": reference["sha"], "binary_sha256": reference["binary_sha256"],
                  "run_id": baseline["run_id"], "host": baseline["host"], "record_sha256": digest}
    return baseline["pairs"], provenance


def p95_ratio(durations):
    rank = (95 * len(durations) + 99) // 100 - 1
    candidate = sorted(a for a, _ in durations)[rank]
    baseline = sorted(b for _, b in durations)[rank]
    return candidate / baseline


def ratio_interval(durations):
    if len(durations) == 5:
        logs = [math.log(a / b) for a, b in durations]
        point = statistics.mean(logs)
        # The five-pair BM-12.b look has four degrees of freedom.
        margin = 2.776445105 * statistics.stdev(logs) / math.sqrt(5)
        return math.exp(point), math.exp(point - margin), math.exp(point + margin)
    rng = random.Random(RESAMPLE_SEED)
    resampled = sorted(p95_ratio(rng.choices(durations, k=len(durations))) for _ in range(RESAMPLES))
    return p95_ratio(durations), resampled[249], resampled[9749]


def compare(record, path, count, accepted_baseline=None):
    comparison = {"status": "pending"}
    record["relative_baseline"] = comparison
    if path is None:
        comparison["reason"] = "no baseline record supplied"
        return "pending"
    if accepted_baseline is None:
        comparison["reason"] = "no accepted baseline build designated"
        return "pending"
    try:
        pairs, provenance = read_baseline(path, record, accepted_baseline)
        durations = paired_durations(pairs, count)
    except (OSError, ValueError, KeyError, TypeError):
        comparison["reason"] = "paired baseline evidence is missing, invalid or incompatible"
        return "pending"

    point, low, high = ratio_interval(durations)
    status = ("match" if high <= STEP_LIMIT else
              "mismatch" if low > STEP_LIMIT and record["host"] == "H1" else "inconclusive")
    statistic = "paired_log_ratio" if count == 5 else "paired_bootstrap_p95_ratio"
    comparison.update(status=status, baseline=provenance, statistic=statistic, pairs=count,
                      ratio=point, lower_ratio=low, upper_ratio=high, limit_ratio=STEP_LIMIT)
    if status in ("match", "mismatch"):
        record["pending_checks"].remove(PENDING)
    return status
