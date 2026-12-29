#!/usr/bin/env python3
"""Produce the S006 undo receipts on the load host: rollback, fixture, C0, BM-01.c, K01 and K02, key-seed.

    ci/s006_undo.py --run-dir DIR --previous SHA --choice log|key --drive 'CMD receipts.py drive'

DIR is the run folder of `ci/s006_cases.py prepare`: the same hosts, revision, seeds, receipt root and host facts.
The previous build is built on the measured host. It opens the s006-log seed with `cell session`, the independent
drive runs K01 and K02 there, and the report is graded from that build's own capture. Each receipt is written by
`s006_host.pack_run` from a sealed result under DIR/undo-results. Anything that could not be shown stays pending
with its reason and gets no receipt. BM-02.a and BM-04.a are timing and are not produced here.
"""
import argparse
import json
import platform
import re
import shlex
import signal
import subprocess
import sys
import uuid
from contextlib import ExitStack
from pathlib import Path

from accept import EXIT, seal
from accept_s003 import checked, seed_receipt
from accept_s004_drills import build_previous, explain
from accept_s006 import PROFILE_SEED, sha
from s006_backend import (attempt_after, controller_sql, host_call, measured_cell, owned_resources, private_json,
                          remote, start_cell)
from s006_cases import ERRORS, Leftover, copy_report, drive, load_context, reclaim, request_for
from s006_host import ROOT, Pending, data, grade_case, pack_run, position, provision_trial

CASES = ("K01", "K02")
BUILD_LIMIT_S, SEED_LIMIT_S = 1500, 1800
SEED, KEY_SEED = "s006-log", "s006-undo-key"
PYTHON = "target/pins/python/bin/python3"


# Measured host.

def previous_on_host(request):
    """Build the previous revision here and run its stock checker."""
    previous = request["previous"]
    folder = Path("target") / "s006-builds" / request["run_id"] / f"undo-{previous[:12]}-{uuid.uuid4().hex[:8]}"
    folder.mkdir(mode=0o700)
    inputs = folder / "stock"
    inputs.mkdir(mode=0o700)
    entry = {}
    binary = build_previous(folder.resolve(), previous, inputs.resolve(), Path(request["pg_bin"]), entry)
    return {"binary": str(binary), "binary_sha256": sha(binary), "BM-01.c": entry["BM-01.c"]}


def c0_on_host(request):
    """A fresh branch must still stand where the seed manifest says the evidence starts."""
    work, _ = measured_cell(request["attempt"], request["port"], "log")
    found = controller_sql(work / "socket", request["port"], Path(request["pg_bin"]),
                           "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'tyn_ev'")
    manifest = data(ROOT / "seeds" / f"{SEED}.json")["start_position"]
    return {"slot": found, "manifest": manifest}


def leftovers_on_host(_request):
    """Every S006 trial resource on this host, whoever started it."""
    names = checked("sudo", "-n", "zfs", "list", "-H", "-r", "-o", "name", "tyn/workers").splitlines()
    scopes = checked("systemctl", "--user", "list-units", "--type=scope", "--no-legend", "--plain").splitlines()
    remaining = [name.strip() for name in names if name.strip() not in ("", "tyn/workers")]
    remaining += [line.split()[0] for line in scopes if line.split() and line.startswith("tyn-s006-")]
    remaining += [str(path) for path in Path("/tmp").glob("tyn-cell-*/socket/.s.PGSQL.*")]
    return {"remaining": sorted(remaining)}


def key_seed_on_host(request):
    """The key ledger starts from a new seed, built by this revision."""
    name = KEY_SEED  # a fixed name, which git ignores; a second build of it is refused and stays pending
    manifest = f"seeds/{name}.json"
    checked(request["binary"], "seed", "build", "--pg-bin", request["pg_bin"], "--dataset", f"tyn/seeds/{name}",
            "--database", "tyn_orders", "--tenant", str(uuid.uuid4()), "--project", str(uuid.uuid4()),
            "--manifest", manifest, "--capture", "key", "--sudo", "--",
            str(ROOT / PYTHON), "-B", str(ROOT / "ci/s006_fixture.py"), timeout=SEED_LIMIT_S - 60)
    receipt = seed_receipt(f"seeds/{name}.json")
    kind = data(ROOT / manifest)["capture"]["kind"]
    if kind != "trigger":
        raise ValueError("the new seed is not a ledger seed")
    return {"seed": receipt, "manifest": manifest, "capture_mode": "key"}


HOST = {"_previous": previous_on_host, "_c0": c0_on_host, "_leftovers": leftovers_on_host,
        "_key_seed": key_seed_on_host}


# Load host.

def on_host(host, operation, request, timeout=None):
    return host_call(host, operation, request, timeout, program="ci/s006_undo.py")


def pending(reason):
    return {"status": "pending", "reason": reason}


def previous_case(context, scenario, previous, binary, command, checks, cleaned):
    """One K case on a branch held by the previous build. `checks` gets fixture and C0 before the script runs.

    `cleaned` gets the scenario once its branch was opened and its resources are confirmed gone.
    """
    leg = uuid.uuid4().hex
    request = request_for(context, "undo", scenario, leg)
    host, pg_bin = remote(request)
    root, output = Path(context["root"]), Path(request["artifact_dir"])
    output.mkdir(mode=0o700, parents=True)
    held = {**request, "build": {**context["build"], "binary": binary}}
    opened = False
    try:
        with ExitStack() as stack:
            try:
                cell, _ = start_cell(stack, held, host, pg_bin, "log", attempt_after(leg, 0), output, "cell")
            except (OSError, RuntimeError, ValueError, KeyError) as error:
                raise Pending(f"the previous build could not open the {SEED} seed ({type(error).__name__}: "
                              f"{error}); see {output / 'cell.stderr'}") from error
            opened = True
            clone = {"attempt": cell.identity, "port": cell.port, "mode": "log", "pg_bin": str(pg_bin)}
            if "fixture" not in checks:
                checks.update(clone_checks(host, clone))
            provision_trial(root, "undo", scenario, None, output / "cell.json")
            truth = drive([*command, "--build", previous], context, "undo", scenario, cell, pg_bin, output)
            cell.command_response("seal", "sealed")
            host_call(host, "_publish_log", {"attempt": cell.identity, "port": cell.port})
            copy_report(cell, output)
            cell.clean()
    finally:
        reclaim(request)
        if opened:
            cleaned.append(scenario)
    report = data(grade_case(root, "undo", scenario, output / "report.json", truth))
    return {"status": "graded", "verdict": report["verdict"], "attempt": report["attempt"]}


def clone_checks(host, clone):
    """The last validated fixture and C0, read on the untouched branch."""
    found = {}
    try:
        rows = host_call(host, "_fixture", {**clone, "fixture_seed": PROFILE_SEED})
        found["fixture"] = {"status": "match", **rows}
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        found["fixture"] = pending(f"the fixture check did not finish ({type(error).__name__}: {error})")
    try:
        c0 = on_host(host, "_c0", clone)
        same = position(c0["slot"]) == position(c0["manifest"])
        found["C0"] = {"status": "match" if same else "mismatch", **c0}
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        found["C0"] = pending(f"C0 could not be read ({type(error).__name__}: {error})")
    return found


def write_receipt(context, name, sha_of_build, choice, run_id, outcome):
    """A sealed result of its own for one receipt, then s006_host packs it. Pending gets no receipt."""
    folder = Path(context["run_dir"]) / "undo-results" / run_id / name
    folder.mkdir(mode=0o700, parents=True)
    result = {"check": name, "run_id": run_id, "sha": sha_of_build, "choice": choice,
              "host_facts_sha256": context["host_facts_sha256"], **outcome}
    private_json(folder / "result.json", result)
    private_json(folder / "evidence.json", {"candidate_sha": context["sha"], "observed": outcome})
    seal(folder)
    if result["status"] == "pending":
        return result
    try:
        pack_run(Path(context["root"]), "undo", name, folder / "result.json",
                 Path(context["run_dir"]) / "host-facts.txt", sha_of_build, choice)
    except (Pending, OSError, ValueError, KeyError, TypeError) as error:
        return {**result, **pending(f"no receipt: {error}")}
    return result


def run(context, previous, choice, command):
    host, pg_bin = remote(context)
    outcomes, checks, cases, cleaned, leftover = {}, {}, {}, [], None
    try:
        built = on_host(host, "_previous", {"run_id": context["run_id"], "previous": previous,
                                            "pg_bin": str(pg_bin)}, BUILD_LIMIT_S)
    except ERRORS as error:
        built = None
        why = f"the previous build or its checker did not finish ({type(error).__name__}: {error})"
    if built is None:
        outcomes["BM-01.c"] = pending(why)
        cases = {case: pending(why) for case in CASES}
    else:
        outcomes["BM-01.c"] = ({"status": built["BM-01.c"], **built} if built["BM-01.c"] in ("match", "mismatch")
                               else {**pending("the previous build's stock checker did not finish"), **built,
                                     "status": "pending"})
        for case in CASES:
            try:
                cases[case] = previous_case(context, case, previous, built["binary"], command, checks, cleaned)
            except Leftover as error:
                leftover = str(error)
                cases[case] = pending(leftover)
                break  # no further clone until the host is clean
            except (Pending, *ERRORS) as error:
                cases[case] = pending(f"{type(error).__name__}: {error}")
    for name in ("fixture", "C0"):
        outcomes[name] = checks.get(name, pending("no branch of the previous build was opened"))
    try:
        found = on_host(host, "_leftovers", {})
        outcomes["rollback"] = {"status": "mismatch" if found["remaining"] else "match", "cleaned": cleaned, **found}
        if not found["remaining"] and not cleaned:
            outcomes["rollback"].update(pending("no branch of the previous build was opened, so nothing was rolled back"))
    except ERRORS as error:
        outcomes["rollback"] = pending(f"the host could not be probed ({type(error).__name__}: {error})")
    if choice == "key":
        try:
            seed = on_host(host, "_key_seed", {"binary": context["build"]["binary"], "pg_bin": str(pg_bin)},
                           SEED_LIMIT_S)
            outcomes["key-seed"] = {"status": "match", **seed}
        except ERRORS as error:
            outcomes["key-seed"] = pending(f"the key seed was not built ({type(error).__name__}: {error})")
    run_id = uuid.uuid4().hex
    receipts = {name: write_receipt(context, name, context["sha"] if name == "key-seed" else previous,
                                    choice, run_id, outcome)
                for name, outcome in outcomes.items()}
    return {"run_id": run_id, "receipts": receipts, "cases": cases, "leftover": leftover}


def main(args):
    if args[:1] and args[0] in HOST:
        if platform.system() != "Linux" or len(args) != 1:
            return EXIT["usage"]
        try:
            print(json.dumps(HOST[args[0]](json.load(sys.stdin))))
            return 0
        except Exception as error:  # the caller only learns that it failed: say why on stderr
            print(f"S006 undo helper: {explain(error)}", file=sys.stderr)
            return EXIT["unfinished"]
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--previous", required=True, help="the accepted S005 build, a full commit ID")
    parser.add_argument("--choice", choices=("log", "key"), required=True)
    parser.add_argument("--drive", type=shlex.split, required=True, help="'PYTHON tools/oracle/receipts.py drive'")
    options = parser.parse_args(args)
    if platform.system() != "Linux":
        print("S006 undo needs a supplied Linux host", file=sys.stderr)
        return EXIT["usage"]
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        context = load_context(options.run_dir)
        if not re.fullmatch(r"[0-9a-f]{40}", options.previous) or options.previous == context["sha"]:
            raise ValueError("--previous must be a full commit ID other than this revision")
        checked("git", "-C", str(ROOT), "merge-base", "--is-ancestor", options.previous, "HEAD")
        done = run(context, options.previous, options.choice, options.drive)
    except ERRORS as error:
        print(f"S006 undo unfinished ({type(error).__name__}: {error})", file=sys.stderr)
        return EXIT["unfinished"]
    print(json.dumps(done, indent=1))
    states = [entry["status"] for entry in done["receipts"].values()]
    if done["leftover"]:
        return EXIT["unfinished"]
    if "mismatch" in states:
        return EXIT["mismatch"]
    done_cases = all(case["status"] == "graded" for case in done["cases"].values())
    return 0 if done_cases and all(state == "match" for state in states) else EXIT["inconclusive"]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
