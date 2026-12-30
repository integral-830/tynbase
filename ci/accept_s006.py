#!/usr/bin/env python3
"""Coordinate S006 on a supplied H1-S, H1-8 or H1 pair.

The load-host driver is invoked as PATH --request request.json --receipt receipt.json.
It must provision fresh isolated trials, exercise the supplied schedule, and close
its resources. Each receipt echoes the request SHA-256 and reports status, cleanup,
and SHA-256 of raw files relative to the request directory. A recorded workload
receipt includes ordered legs with pair, mode, attempt and outcome. P1 reports
committed counts and censored legs include their deadlines. A verified P1D
capture leg reports seal_ns from seal request to report fsync on the same
monotonic clock. Oracle verification determines the outcome after the timer
ends. The analysis request binds its confidence bounds to the recorded receipts.

--first-look runs calibration, the first pairs of the fixed P1 schedule and a short
P1D sample. It needs no oracle evidence, runs no analysis and always ends
inconclusive. --resume RUN_ID continues a stopped one: recorded stages and pairs
that finished in every mode are kept, the rest is run again and listed as discarded.
It is kept apart from a full run, which starts at pair 1. With P1 legs shorter than
the profile's it is marked a rehearsal, and only then may a leg have under 100,000 commits.
"""

import argparse
import hashlib
import json
import math
import os
import platform
import random
import re
import signal
import subprocess
import sys
import tomllib
import uuid
from pathlib import Path

from accept import EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL_HOSTS, Stop
from accept_s002 import clean_head, measured_versions, stop_group
from accept_s003 import Remote, checked, write
from host_setup import CPU_LATENCY_CHECK, cpu_latency_is_zero

MODES = ("off", "log", "key", "append", "summary")
RIVALS = MODES[2:]
PROFILE_SEED = 20260926
LOAD_PAIRS = 30
LOSERS = {"wide_rows": {"rows": 1_000_000, "row_width_bytes": 2048},
          "hot_key": {"touched_keys": 1, "writes": 100_000},
          "unrelated_writes": {"same_unrelated_rate": True}}
CHECKS = ("G09", "G10", "N17", "N21", "N22", "N23", "ledger_protections", "commit_before_result",
          "R4", "R6", "prior_gates", "undo")
# Founder's decision: these two may be left out, and the report says so. They never count as a match.
MAY_NOT_RUN = ("G09", "R6")
FORMAT = "tyn-s006-measurement/1"
REPORT_BINDING = "tyn-s006-report-binding/1"
DIGEST = re.compile(r"[0-9a-f]{64}")


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def number(value, minimum=None):
    if (type(value) not in (int, float) or abs(value) > sys.float_info.max or not math.isfinite(value)
            or (minimum is not None and value < minimum)):
        raise ValueError("invalid measurement")
    return value


def bounds(value, minimum=None):
    low, high = value
    if number(low, minimum) > number(high, minimum):
        raise ValueError("reversed confidence interval")
    return low, high


def schedule(pairs):
    """Every matched block includes all modes. Adjacent blocks reverse their order."""
    rng = random.Random(PROFILE_SEED)
    order = list(MODES)
    rows = []
    for pair in range(1, pairs + 1):
        if pair % 2:
            rng.shuffle(order)
        else:
            order.reverse()
        rows.append(list(order))
    return rows


# Founder's decision for the first S006, 30 December 2026: 120 s measured after 30 s warm-up, not 300 after 60.
P1_SECONDS, P1_WARMUP = 120, 30


def workload_stages(rate, seal_pairs):
    yield "P1", {"profile": "P1", "trials": 1, "touched_keys": 100, "clients_per_trial": 32,
                 "duration_seconds": P1_SECONDS, "warmup_seconds": P1_WARMUP, "checkpoint_at_share": 0.5,
                 "offered_rate": rate, "schedule": schedule(LOAD_PAIRS)}
    for trials in (1, 8):
        yield f"P1D-{trials}", {"profile": "P1D", "trials": trials, "touched_keys": 10_000,
                                "seal_start": "seal_request", "seal_end": "durable_report_fsynced",
                                "seal_form": "local", "oracle_verification": "outside_timer",
                                "batch_start": "submission", "schedule": schedule(seal_pairs)}
    for name, workload in LOSERS.items():
        yield name, {"profile": "P1D", "trials": 1, "schedule": schedule(2), **workload}


def run_driver(driver, request, receipt, seconds, directory):
    with (directory / "private.log").open("ab") as log:
        process = subprocess.Popen([driver, "--request", request, "--receipt", receipt], cwd=ROOT,
                                   stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        try:
            return process.wait(timeout=seconds)
        finally:
            stop_group(process)


def artifacts(directory, manifest):
    if not isinstance(manifest, dict) or not manifest:
        raise ValueError("missing raw artifacts")
    directory = directory.resolve()
    for name, digest in manifest.items():
        relative = Path(name)
        path = directory / relative
        if (relative.is_absolute() or not relative.parts or any(
                part == ".." or not re.fullmatch(r"[a-zA-Z0-9_.-]+", part) for part in relative.parts)
                or path.resolve() != path
                or not path.is_file() or not DIGEST.fullmatch(digest) or sha(path) != digest):
            raise ValueError("raw artifact is unavailable or its digest differs")


def seal(directory):
    # Raw trial files can exceed memory. Only hash ordinary files inside this run.
    files = []
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory)
        if relative == Path("SHA256SUMS") and not path.is_symlink():
            continue
        if path.is_symlink() or any(not re.fullmatch(r"[a-zA-Z0-9_.-]+", part) for part in relative.parts):
            raise ValueError("unexpected path in measurement evidence")
        if path.is_file():
            files.append(f"{sha(path)}  {relative.as_posix()}\n")
    (directory / "SHA256SUMS").write_text("".join(files), encoding="utf-8")


# The exit status of a run that stopped because the first pair of a stage was broken.
BROKEN, BROKEN_EXIT = "broken first pair", 5


def set_aside(path):
    """Keep an earlier attempt's file under a new name. Nothing is overwritten."""
    number_ = 1
    while (kept := path.with_name(f"{path.stem}-{number_}{path.suffix}")).exists():
        number_ += 1
    path.rename(kept)


def stage(driver, root, common, name, spec, timeout, report, run=run_driver, resume=False):
    directory = root / name
    directory.mkdir(mode=0o700, exist_ok=resume)
    request = directory / "request.json"
    receipt = directory / "receipt.json"
    wanted = {"format": FORMAT, **common, "stage": name, **spec}
    if not request.exists():
        write(request, wanted)
    elif json.loads(request.read_text()) != json.loads(json.dumps(wanted)):
        raise Stop("usage", f"{name} was started with other settings")
    request_sha = sha(request)
    summary = {"status": "unfinished", "request_sha256": request_sha}
    report[name] = summary
    done = False
    if receipt.exists():
        done = name != "cleanup" and json.loads(receipt.read_text())["status"] == "recorded"
        if not done:
            if name == "calibration":
                raise Stop("usage", "calibration did not finish: start a new run")
            set_aside(receipt)
    elif resume and name == "calibration" and any(path != request for path in directory.iterdir()):
        raise Stop("usage", "calibration did not finish: start a new run")
    code = 0 if done else run(driver, request, receipt, timeout, directory)
    summary["exit_code"] = code
    if code != 0:
        raise Stop("unfinished", f"{name} driver failed")
    if receipt.is_symlink() or sha(request) != request_sha:
        raise ValueError("request or receipt path changed")
    actual = json.loads(receipt.read_text())
    summary["receipt_sha256"] = sha(receipt)
    if actual["format"] != FORMAT or actual["request_sha256"] != request_sha:
        raise ValueError("receipt does not identify its request")
    if actual["status"] in ("pending", "inconclusive", "unfinished", "mismatch"):
        summary["status"] = actual["status"]
        if actual.get("broken"):
            raise Stop("unfinished", f"{BROKEN}: {name}, {actual['reason']}")
        raise Stop("inconclusive" if actual["status"] == "pending" else actual["status"], f"{name} evidence is {actual['status']}")
    if actual["status"] != "recorded" or actual.get("cleanup") != "complete":
        raise Stop("unfinished", f"{name} cleanup is unconfirmed")
    if name != "cleanup":
        artifacts(directory, actual["artifacts"])
    if "schedule" in spec:
        expected = [(pair, mode) for pair, order in enumerate(spec["schedule"], 1) for mode in order]
        if [(leg["pair"], leg["mode"]) for leg in actual["legs"]] != expected:
            raise ValueError("paired schedule incomplete or out of order")
        if any(leg["outcome"] not in ("verified", "censored", "wrong") for leg in actual["legs"]):
            raise ValueError("unobserved leg in a recorded phase")
        ids = [leg["attempt"] for leg in actual["legs"]]
        if len(ids) != len(set(ids)) or any(not isinstance(value, str) or not value for value in ids):
            raise ValueError("missing or duplicate trial identity")
        for leg in actual["legs"]:
            if leg["outcome"] == "censored":
                number(leg["deadline_ns"], 1)
            if name == "P1" and leg["outcome"] == "verified" and not {**common, **spec}.get("rehearsal"):
                if type(leg["committed"]) is not int or leg["committed"] < 100_000:
                    raise Stop("inconclusive", "P1 p99 needs at least 100000 commits per leg")
    summary["status"] = "recorded"
    if actual.get("rerun"):
        summary["rerun_pairs"] = [{"pair": record["pair"], "modes_that_skipped": record["modes_that_skipped"]}
                                  for record in actual["rerun"]]
    return actual


def verdicts(path, head, host_key):
    source = json.loads(path.read_text())
    if source["sha"] != head or source["host_facts_sha256"] != host_key:
        raise ValueError("oracle evidence does not belong to this host and revision")
    artifacts(path.parent, source["artifacts"])
    frozen = json.loads((ROOT / "tests/cases/S006/expected.json").read_text())
    expected = {case: json.loads((ROOT / "fixtures/kcases" / f"{case.lower()}.json").read_text())
                      ["runs"][0]["verdict"] for case in frozen["required_k_cases"]}
    statuses = source["checks"]
    failed = [case for case in CHECKS if statuses.get(case) == "mismatch"]
    pending = [case for case in CHECKS if statuses.get(case) not in ("match", "mismatch")
               and not (case in ("R4", "R6") and statuses.get(case) == "recorded")
               and not (case in MAY_NOT_RUN and statuses.get(case) == "not run")]
    findings = {}
    for mode in MODES[1:]:
        seen = source["methods"][mode]["k_verdicts"]
        if set(seen) != set(expected) or any(value not in ("PASS", "FAIL", "UNKNOWN") for value in seen.values()):
            raise Stop("inconclusive", "due oracle verdicts are incomplete")
        findings[mode] = seen == expected
        if mode in ("log", "key"):
            checks = {"N21": "FAIL", "N23": "FAIL"}
            if mode == "key":
                checks.update(N17="UNKNOWN", N22="FAIL")
            observed = source["methods"][mode]["negative_verdicts"]
            if any(observed.get(case) not in ("PASS", "FAIL", "UNKNOWN") for case in checks):
                findings[mode] = None
                pending.append(f"{mode} correctness")
                continue
            findings[mode] &= all(observed[case] == answer for case, answer in checks.items())
    return findings, pending, failed


def left_out(path):
    statuses = json.loads(path.read_text()).get("checks", {})
    return [case for case in MAY_NOT_RUN if statuses.get(case) == "not run"]


def bind_choice(decision, choice, pending, failed):
    """prior_gates and undo were judged for one ledger. They say nothing about another."""
    if decision and choice != ("key" if decision == "switch_to_key_ledger" else "log"):
        other = {"prior_gates", "undo"}
        pending = [*pending, *sorted(other - set(pending))]
        failed = [check for check in failed if check not in other]
    return pending, failed


def upper(value, maximum):
    low, high = bounds(value, 0)
    return "match" if high <= maximum else "mismatch" if low > maximum else "inconclusive"


def effect(record, valid, final_seal):
    if not valid:
        return "missed"
    lower, _ = bounds(record["ledger_increase"])
    seal = upper(record["seal_ratio"], 0.50)
    if seal == "match" or (lower >= 0.05 and bounds(record["median_contrast_ns"])[1] <= 0
                           and bounds(record["cpu_contrast_ns_per_row"])[1] <= 0):
        return "met"
    return "pending" if seal == "inconclusive" and not final_seal else "missed"


def selection(log, key, effects):
    if not log and not key:
        return "stop"
    if key and (not log or effects["key"] == "missed"):
        return "switch_to_key_ledger"
    if "pending" in effects.values():
        return None
    if all(state == "met" for state in effects.values()):
        return "continue_with_claim"
    return "continue_without_claim"


def _not_judged(state, *names):
    return {name: {"state": state, "decided": "2026-12-30", "by": "founder"} for name in names}


# What the first S006 does not judge. Recorded in every result; never a pass and never measured.
NOT_JUDGED = {**_not_judged("not applicable: no previous build", "mean_previous", "cpu_previous", "p99_previous",
                            "seal_previous"),
              **_not_judged("moved to S018 with BM-01.b", "batch_r2", "batch_previous", "batch_release")}


# Why a row keeps a method from being chosen (VALIDATION.md, BM-02.a and BM-02.e).
WHY = {"mismatch": "over the limit", "inconclusive": "not shown to be within the limit"}


def decide(analysis, correct, unusable, ineligible, seal_pairs, host="H1"):
    metrics = analysis["methods"]
    eligible, reasons = {}, {}
    for method in ("log", "key"):
        m = metrics[method]
        if not m:
            eligible[method], reasons[method] = False, {"P1": "a leg of it was not verified"}
            continue
        means = {name: upper(m[name], 1.05) for name in ("mean_off", "cpu_off")}
        # The p99 step rule fails only with an interval wholly above the limit.
        p99 = bounds(m["p99_off"], 0)[0] <= 1.05
        eligible[method] = (None if correct[method] is None else
                            correct[method] and method not in ineligible and p99
                            and all(state == "match" for state in means.values()))
        reasons[method] = {name: WHY[state] for name, state in means.items() if state != "match"}
        if not p99:
            reasons[method]["p99_off"] = WHY["mismatch"]
    effects = {rival: effect(analysis["effects"][rival], not ({"log", rival} & unusable), seal_pairs == 400)
               for rival in RIVALS}
    decision = None if None in eligible.values() else selection(eligible["log"], eligible["key"], effects)
    result = {"eligible": eligible, "reasons": reasons, "effects": effects, "provisional_decision": decision, "status": "inconclusive",
              "not_judged": NOT_JUDGED}
    if decision == "stop":
        result["status"] = "mismatch"
    elif decision:
        chosen = "key" if decision == "switch_to_key_ledger" else "log"
        gates = {}
        interval = metrics[chosen].get("seal_p95_ns")
        gates["seal_p95_ns"] = ("inconclusive" if interval is None or chosen in unusable
                                else upper(interval, 2_000_000_000))
        # A fixed limit missed on the small host decides nothing; ratios on one host stay final.
        if host in SMALL_HOSTS and gates["seal_p95_ns"] == "mismatch":
            gates["seal_p95_ns"] = "inconclusive"
        result.update(selected_gates=gates, status="mismatch" if "mismatch" in gates.values() else
                      "inconclusive" if "inconclusive" in gates.values() else "match")
    return result


def measure(driver, directory, common, correct, seal_pairs, timeout, report, run=run_driver):
    attempted = False
    result = {"status": "unfinished", "provisional_decision": None}
    try:
        attempted = True
        pilot = stage(driver, directory, common, "calibration", {"mode": "off"}, timeout, report, run)
        rate = number(pilot["maximum_commits_per_second"], 1) * 0.70
        unusable, ineligible, losing_incomplete, lost = set(), set(), set(), {}
        seen = set()
        for name, spec in workload_stages(rate, seal_pairs):
            phase = stage(driver, directory, common, name,
                          {"reuse_sessions": True, "fresh_clones": True, **spec}, timeout, report, run)
            for leg in phase["legs"]:
                if leg["attempt"] in seen:
                    raise ValueError("trial reused across phases")
                seen.add(leg["attempt"])
                if name in LOSERS:
                    # Founder's decision: a method over the time limit, or one that skips on its own account,
                    # has lost that case. It is reported, and the run goes on.
                    if leg["outcome"] == "censored" and (leg["deadline_ns"] >= LOSER_LIMIT_NS
                                                         or leg["mode"] not in ("off", "log")):
                        lost.setdefault(name, []).append(leg["mode"])
                    elif leg["outcome"] != "verified":
                        losing_incomplete.add(name)
                    continue
                mode = leg["mode"]
                if leg["outcome"] != "verified":
                    unusable.add(mode)
                    if leg["outcome"] == "wrong" or name == "P1":
                        ineligible.add(mode)
                elif "seal_end" in spec and mode != "off":
                    if (seal_ns := leg.get("seal_ns")) is None:
                        unusable.add(mode)
                    else:
                        number(seal_ns, 0)
        if "off" in unusable:
            raise Stop("inconclusive", "the matched capture-off comparison is incomplete")
        if losing_incomplete:
            raise Stop("inconclusive", "losing-case evidence is incomplete: " + ", ".join(sorted(losing_incomplete)))
        analysis = stage(driver, directory, common, "analysis",
                         {"inputs": {name: item["receipt_sha256"] for name, item in report.items()},
                          "load_pairs": LOAD_PAIRS, "seal_pairs": seal_pairs,
                          "trial_concurrency": [1, 8], "bootstrap_resamples": 10_000,
                          "effect_units": "paired original units", "separate_concurrency_bounds": True,
                          "no_speed_evidence": sorted(unusable)},
                         timeout, report, run)
        result = decide(analysis["bounds"], correct, unusable, ineligible, seal_pairs, common.get("host", "H1"))
        result["censored_and_lost"] = {name: sorted(set(modes)) for name, modes in lost.items()}
    except Stop as error:
        result.update(status=error.status, reason=str(error))
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError,
            SystemExit, KeyboardInterrupt) as error:
        result.update(reason=f"measurement incomplete ({type(error).__name__})")
    finally:
        if attempted:
            try:
                stage(driver, directory, common, "cleanup", {}, 120, report, run)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError, Stop,
                    subprocess.SubprocessError, SystemExit, KeyboardInterrupt):
                result.update(status="unfinished", reason="measured-host cleanup not confirmed",
                              provisional_decision=None)
    try:
        for name, summary in report.items():
            if summary["status"] != "recorded":
                continue
            path = directory / name / "receipt.json"
            if path.is_symlink() or sha(path) != summary["receipt_sha256"]:
                raise ValueError("stage receipt changed")
            if name != "cleanup":
                artifacts(path.parent, json.loads(path.read_text())["artifacts"])
    except (OSError, ValueError, KeyError, TypeError):
        result.update(status="unfinished", reason="measured receipts changed", provisional_decision=None)
    return result


LOSER_LIMIT_NS = 900 * 10**9

FIRST_LOOK = "first look: not a gate, no verdict, no choice of method"


def first_look(driver, directory, common, options, timeout, report, run=run_driver):
    """The first pairs of the fixed P1 schedule and a short P1D sample. It never passes and never chooses."""
    result = {"status": "unfinished", "provisional_decision": None}
    resume = bool(options.resume)

    def step(name, spec, limit=timeout):
        return stage(driver, directory, common, name, spec, limit, report, run, resume)

    try:
        if resume:  # reclaim whatever a killed session left on the measured host
            step("cleanup", {}, 120)
        rate = number(step("calibration", {"mode": "off"})["maximum_commits_per_second"], 1) * 0.70
        specs = dict(workload_stages(rate, 100))
        specs["P1"].update(schedule=specs["P1"]["schedule"][:options.p1_pairs],
                           duration_seconds=options.p1_seconds, warmup_seconds=options.p1_warmup)
        for name in options.stage or ("P1", "P1D-1", "P1D-8"):
            if name != "P1":
                specs[name]["schedule"] = specs[name]["schedule"][:options.sample_pairs]
            step(name, {"reuse_sessions": True, "fresh_clones": True, "first_look": True, **specs[name]})
        result.update(status="inconclusive", reason=FIRST_LOOK)
    except Stop as error:
        result.update(status=error.status, reason=str(error))
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError,
            SystemExit, KeyboardInterrupt) as error:
        result.update(reason=f"measurement incomplete ({type(error).__name__})")
    finally:
        try:
            step("cleanup", {}, 120)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, Stop,
                subprocess.SubprocessError, SystemExit, KeyboardInterrupt):
            result.update(status="unfinished", reason="measured-host cleanup not confirmed")
    return result


def latency_held():
    """True when this host holds the zero CPU wake-up latency request that timing runs need."""
    done = subprocess.run(CPU_LATENCY_CHECK, capture_output=True, text=True, timeout=10)
    return done.returncode == 0 and cpu_latency_is_zero(done.stdout)


def measured_host(remote, pg_bin, host="H1"):
    # Remote.helper runs accept_s003.py, which has no _host mode.
    return json.loads(checked(*remote.command("target/pins/python/bin/python3", "-B", "ci/accept_s006.py",
                                              "_host", pg_bin, host), timeout=30))


def main(args):
    if args[:1] == ["_host"]:
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        print(json.dumps({"boot": boot, "sha": clean_head(), "versions": measured_versions(args[1], args[2]),
                          "latency_held": latency_held()}))
        return 0
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--host", choices=[*SMALL_HOSTS, "H1"], required=True)
    parser.add_argument("--host-facts", type=Path, required=True)
    parser.add_argument("--measured", help="SSH alias of the measured host")
    parser.add_argument("--remote-root", help="absolute clean checkout on the measured host")
    parser.add_argument("--pg-bin", default="/usr/lib/postgresql/18/bin")
    parser.add_argument("--driver", type=Path, help="operator-supplied S006 workload and statistics executable")
    parser.add_argument("--oracle-evidence", type=Path, help="independent case receipts from this host and revision")
    parser.add_argument("--seal-pairs", type=int, choices=(100, 200, 400), default=100)
    parser.add_argument("--first-look", action="store_true", help=FIRST_LOOK)
    parser.add_argument("--stage", action="append", choices=["P1", "P1D-1", "P1D-8"], help="first look only")
    parser.add_argument("--p1-pairs", type=int, default=10, help="first look only")
    parser.add_argument("--sample-pairs", type=int, default=2, help="P1D pairs, first look only")
    parser.add_argument("--p1-seconds", type=int, default=P1_SECONDS, help="shorten for a rehearsal, first look only")
    parser.add_argument("--p1-warmup", type=int, default=P1_WARMUP, help="first look only")
    parser.add_argument("--resume", help="run id of a stopped first look: its finished pairs are kept")
    options = parser.parse_args(args)
    changed = [name for name in ("stage", "p1_pairs", "sample_pairs", "p1_seconds", "p1_warmup", "resume")
               if getattr(options, name) != parser.get_default(name)]
    if changed and not options.first_look:
        parser.error("these options belong to --first-look: " + ", ".join(changed))
    if not (1 <= options.p1_pairs <= LOAD_PAIRS and 1 <= options.sample_pairs <= 100
            and options.p1_seconds > 0 and options.p1_warmup >= 0):
        parser.error("a first look takes 1 to 30 P1 pairs, 1 to 100 sample pairs and positive durations")
    if options.resume and not re.fullmatch(r"[0-9a-f]{32}", options.resume):
        parser.error("--resume takes a run id")
    try:
        facts = options.host_facts.read_text()
        if not facts.strip() or REHEARSAL_MARK in facts or (REDUCED_MARK in facts) != (options.host in SMALL_HOSTS):
            raise ValueError("host facts must describe the claimed host")
        head = clean_head()
    except (OSError, ValueError, RuntimeError):
        print("S006: invalid host facts or checkout", file=sys.stderr)
        return EXIT["usage"]
    run_id = options.resume or uuid.uuid4().hex
    folder = ROOT / "bench/results/S006" / run_id
    facts_file = folder / "host-facts.txt"
    if options.resume:
        if not (folder / "common.json").is_file() or facts_file.read_text() != facts:
            print("S006: nothing to resume here with these host facts", file=sys.stderr)
            return EXIT["usage"]
        if (folder / "run.json").exists():
            set_aside(folder / "run.json")
    else:
        folder.mkdir(parents=True, mode=0o700)
        facts_file.write_text(facts)
    common = {"step": "S006", "run_id": run_id, "sha": head, "host": options.host,
              "host_facts_sha256": sha(facts_file), "fixture_seed": PROFILE_SEED}
    if options.first_look:
        common["first_look"] = True
        if options.p1_seconds < P1_SECONDS or options.p1_warmup < P1_WARMUP:
            common["rehearsal"] = True
    report = {}
    result = {"status": "unfinished", "provisional_decision": None}
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        if options.driver is None or (options.oracle_evidence is None and not options.first_look):
            raise Stop("inconclusive", "S006 needs the measured workload driver and independent oracle evidence")
        if not options.measured or not options.remote_root or not Path(options.remote_root).is_absolute():
            raise Stop("usage", "provide the separate measured host alias and its absolute checkout")
        pins = tomllib.loads((ROOT / "versions.toml").read_text())
        if platform.system() != "Linux" or platform.python_version() != pins["python"]["version"]:
            raise Stop("usage", "use pinned Python on a separate Linux load host")
        remote = Remote(options)
        measured = measured_host(remote, options.pg_bin, options.host)
        if (measured["sha"] != head or uuid.UUID(measured["boot"]) ==
                uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip())):
            raise Stop("usage", "load and measured hosts must run the same revision on separate boots")
        if not (latency_held() and measured.get("latency_held")):
            raise Stop("usage", "both hosts must hold the zero CPU latency request")
        driver = options.driver.resolve(strict=True)
        if not driver.is_file() or not os.access(driver, os.X_OK):
            raise Stop("usage", "the workload driver must be executable")
        common.update(measured_versions=measured["versions"], driver_sha256=sha(driver))
        target = {"measured_alias": options.measured, "remote_root": str(options.remote_root), "pg_bin": options.pg_bin}
        oracle = None
        if options.first_look:
            saved = folder / "common.json"
            if not options.resume:
                write(saved, common)
            elif json.loads(saved.read_text()) != common:
                raise Stop("usage", "the revision, host, versions or driver differ from the stopped run")
            result = first_look(driver, folder, {**common, "target": target}, options, 18 * 3600, report)
        else:
            oracle = options.oracle_evidence.resolve(strict=True)
            common["oracle_sha256"] = sha(oracle)
            correct, pending, failed = verdicts(oracle, head, common["host_facts_sha256"])
            result = measure(driver, folder, {**common, "target": target}, correct, options.seal_pairs, 18 * 3600, report)
            pending, failed = bind_choice(result.get("provisional_decision"),
                                          json.loads(oracle.read_text()).get("choice"), pending, failed)
            result.update(pending_checks=pending, failed_checks=failed, not_run_checks=left_out(oracle))
            if failed and result["status"] in ("match", "inconclusive"):
                result.update(status="mismatch", reason="an independent S006 check failed")
            if pending and result["status"] == "match":
                result.update(status="inconclusive", reason="independent S006 checks remain pending")
        if (clean_head() != head or sha(driver) != common["driver_sha256"]
                or (oracle and sha(oracle) != common["oracle_sha256"])
                or measured_host(remote, options.pg_bin, options.host) != measured or not latency_held()):
            raise Stop("mismatch", "a host, the revision, driver or oracle evidence changed")
    except Stop as error:
        result = {"status": error.status, "reason": str(error), "provisional_decision": None}
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError,
            SystemExit, KeyboardInterrupt) as error:
        result = {"status": "unfinished", "reason": f"S006 incomplete ({type(error).__name__})",
                  "provisional_decision": None}
    finally:
        summary = folder / "run.json"
        write(summary, {**common, **result, "stages": report})
        try:
            seal(folder)
        except (OSError, ValueError):
            result.update(status="unfinished", reason="could not seal the evidence", provisional_decision=None)
            write(summary, {**common, **result, "stages": report})
    print(json.dumps({"status": result["status"], "host": options.host, "results": str(folder)}))
    return BROKEN_EXIT if result.get("reason", "").startswith(BROKEN) else EXIT[result["status"]]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
