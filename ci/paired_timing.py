#!/usr/bin/env python3
"""Record a tyn-paired-timing/1 receipt for BM-04.a or BM-12.b.

Run one side-by-side pair after another, the designated earlier binary against
the release build of this clean checkout. A fixed seed picks which side starts
each couple of pairs, and the second pair runs in the reverse order. The receipt is bench/results/<step>/paired-<run id>/paired.json with
SHA256SUMS beside it. Pass it to `ci/run accept <step> --baseline`. This records
timings only; ci/accept_baseline.py judges them.

BM-04.a runs on the load host:
  python3 -B ci/paired_timing.py BM-04.a --host H1 --host-facts FILE \\
      --measured ALIAS --remote-root DIR --seed ID \\
      --baseline-binary PATH_ON_MEASURED_HOST --accepted-baseline SHA BINARY_SHA256
BM-12.b runs on the measured host:
  python3 -B ci/paired_timing.py BM-12.b --host H1 --host-facts FILE \\
      --baseline-binary PATH --accepted-baseline SHA BINARY_SHA256
"""

import argparse
import hashlib
import json
import random
import re
import signal
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import accept_s002
import accept_s003
from accept import EXIT, ROOT, SMALL_HOSTS, Stop, seal
from accept_baseline import RESAMPLE_SEED, paired_durations

FAILURES = (OSError, RuntimeError, ValueError, KeyError, TypeError, IndexError,
            subprocess.SubprocessError, SystemExit, KeyboardInterrupt)


def orders(count):
    """A fixed random first side for each couple of pairs; the second pair of a couple reverses it."""
    rng = random.Random(RESAMPLE_SEED)
    result = []
    while len(result) < count:
        first = rng.sample(("baseline", "candidate"), 2)
        result += [first, first[::-1]]
    return result[:count]


def starts(options, record, folder):
    """BM-04.a: submission to client ready, on the load host clock."""
    remote = accept_s003.Remote(options)
    remote.attempts_path = folder / "attempts.json"
    facts, sha = accept_s003.preflight(options, remote)
    (folder / "host-facts.txt").write_text(facts)
    reference_sha, digest = options.accepted_baseline
    if reference_sha == sha:
        raise ValueError("the earlier build must be another revision")
    directories = {side: Path(f"/tmp/tyn-s003-{uuid.uuid4().hex}") for side in ("baseline", "candidate")}
    remote.helper("_prepare_baseline", directories["baseline"], options.baseline_binary, digest)
    prepared = json.loads(remote.helper("_prepare", directories["candidate"], options.pg_bin, options.host,
                                        options.seed, sha, timeout=660))
    built = prepared["build"]
    if built["sha"] != sha or built["profile"] != "release":
        raise ValueError("invalid measured release build receipt")
    record.update(versions=prepared["versions"], seed=prepared["seed"],
                  baseline={"sha": reference_sha, "binary_sha256": digest},
                  candidate={"sha": sha, "binary_sha256": built["binary_sha256"]})
    for sides in orders(accept_s003.STARTS):
        legs = []
        record["pairs"].append(legs)
        for side in sides:
            observed, _ = accept_s003.run_once(remote, directories[side], directories[side] / "noop.sql", "bm04a")
            start = remote.attempts[-1]["submitted_ns"]
            legs.append({"side": side, "attempt": observed["attempt"], "status": "match",
                         "start_ns": start, "end_ns": start + observed["client_ready_ns"]})
    if remote.helper("_manifest", options.seed).strip() != prepared["seed"]["file_sha256"]:
        raise ValueError("the seed manifest changed during the run")
    return accept_s003.STARTS


def builds(options, record, folder):
    """BM-12.b: completed load to confirmed fast shutdown, on the measured host clock."""
    facts, versions = accept_s002.preflight(options)
    (folder / "host-facts.txt").write_text(facts)
    sha = accept_s002.clean_head()
    reference_sha, digest = options.accepted_baseline
    if reference_sha == sha:
        raise ValueError("the earlier build must be another revision")
    with tempfile.TemporaryDirectory(prefix="tyn-bm12b-pair-") as temporary:
        binaries = {side: Path(temporary) / side for side in ("baseline", "candidate")}
        for directory in binaries.values():
            directory.mkdir()
        data = Path(options.baseline_binary).read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("the earlier binary differs from the designated digest")
        (binaries["baseline"] / "tynbase").write_bytes(data)
        (binaries["baseline"] / "tynbase").chmod(0o700)
        built = accept_s002.release_build(binaries["candidate"], sha)
        record.update(versions=versions, baseline={"sha": reference_sha, "binary_sha256": digest},
                      candidate={"sha": sha, "binary_sha256": built["binary_sha256"]})
        for index, sides in enumerate(orders(accept_s002.BUILDS)):
            legs = []
            record["pairs"].append(legs)
            for side in sides:
                dataset = f"{accept_s002.PARENT}/bm12b-{record['run_id']}-{index}-{side}"
                if dataset in accept_s002.datasets():
                    raise RuntimeError("seed dataset already exists")
                directory = folder / f"{index}-{side}"
                directory.mkdir()
                options.tynbase = binaries[side] / "tynbase"
                sample = {"dataset": dataset}
                try:
                    accept_s002.build(options, directory, dataset, sample)
                finally:
                    sample["cleanup"] = accept_s002.cleanup(dataset)
                    (directory / "sample.json").write_text(json.dumps(sample, indent=1) + "\n")
                legs.append({"side": side, "attempt": dataset, "status": "match",
                             "start_ns": sample["loaded_ns"], "end_ns": sample["stopped_ns"]})
    return accept_s002.BUILDS


BENCHMARKS = {"BM-04.a": ("S003", starts), "BM-12.b": ("S002", builds)}


def main(args):
    parser = argparse.ArgumentParser(prog="ci/paired_timing.py", allow_abbrev=False, description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("benchmark", choices=sorted(BENCHMARKS))
    parser.add_argument("--host", choices=["H1", *SMALL_HOSTS], required=True)
    parser.add_argument("--host-facts", type=Path, required=True)
    parser.add_argument("--baseline-binary", required=True, help="the accepted earlier tynbase, on the measured host")
    parser.add_argument("--accepted-baseline", nargs=2, metavar=("SHA", "BINARY_SHA256"), required=True)
    parser.add_argument("--pg-bin", type=Path, default=Path("/usr/lib/postgresql/18/bin"))
    parser.add_argument("--measured", help="SSH alias of the measured host (BM-04.a)")
    parser.add_argument("--remote-root", help="clean checkout on the measured host (BM-04.a)")
    parser.add_argument("--seed", help="seed ID (BM-04.a)")
    parser.add_argument("--database", default="tyn_orders")
    options = parser.parse_args(args)
    reference_sha, digest = options.accepted_baseline
    if not re.fullmatch(r"[0-9a-f]{40}", reference_sha) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        parser.error("--accepted-baseline needs a 40-hex revision and a 64-hex binary digest")
    if options.benchmark == "BM-04.a":
        if not (options.measured and options.remote_root and options.seed):
            parser.error("BM-04.a needs --measured, --remote-root and --seed")
        if not Path(options.remote_root).is_absolute() or not re.fullmatch(r"[a-zA-Z0-9_]+", options.database):
            parser.error("--remote-root must be absolute and --database a plain name")

    step, measure = BENCHMARKS[options.benchmark]
    run_id = uuid.uuid4().hex
    folder = ROOT / "bench/results" / step / f"paired-{run_id}"
    folder.mkdir(parents=True)
    record = {"format": "tyn-paired-timing/1", "benchmark": options.benchmark, "profile": "P1",
              "host": options.host, "run_id": run_id, "status": "unfinished", "pairs": []}
    previous = signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        count = measure(options, record, folder)
        paired_durations(record["pairs"], count)
        record["status"] = "recorded"
    except (Stop, *FAILURES) as error:
        # Nothing timed yet means an input or host is missing; a partial run is never usable.
        record["status"] = (error.status if isinstance(error, Stop) else
                            "unfinished" if record["pairs"] else "pending")
        record["reason"] = accept_s003.failure_reason(error)
    finally:
        signal.signal(signal.SIGTERM, previous)
        (folder / "paired.json").write_text(json.dumps(record, indent=1) + "\n")
        seal(folder)
    print(json.dumps({"status": record["status"], "receipt": str(folder / "paired.json")}))
    return 0 if record["status"] == "recorded" else EXIT.get(record["status"], EXIT["inconclusive"])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
