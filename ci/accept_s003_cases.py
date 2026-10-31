"""Use the sealed capture path for the S003 branch verdict regression."""

import json
import subprocess
import sys
from types import SimpleNamespace
from pathlib import Path

from accept import ROOT, Stop
from accept_s003 import fixture_directory, seed_path
from accept_s004 import (CASES, FAULTS, capture_case, check_case, fixture, initial_rows,
                         observed_trace, position, verified_rows, verify_sql)

sys.path.insert(0, str(ROOT / "tools" / "oracle"))
from check import WRITER, compare, grade, load  # noqa: E402


def oracle_table(rows):
    return {"type": "int4", "rows": {int(row[0]): {"id": int(row[0]), "status": row[1], "pad": row[2]} for row in rows}}


def branch_grade(capture, initial, rows, record, run, status):
    if status != "match" or capture.get("writers_gone") is not True or capture.get("prepared_empty") is not True:
        return {"status": "pending", "verdict": "UNKNOWN", "reason": "coverage_incomplete"}
    changes = compare(oracle_table(initial), oracle_table(rows))
    keys = []
    for entry in capture["touched"]:
        encoded = bytes.fromhex(entry["key"])
        if len(encoded) < 9 or int.from_bytes(encoded[:4], "big") != 20 or int.from_bytes(encoded[4:8], "big") != len(encoded) - 8:
            raise ValueError("invalid captured bigint key")
        key = encoded[8:].decode("ascii")
        if key != str(int(key)):
            raise ValueError("noncanonical captured bigint key")
        keys.append(key)
    seen = {"writers": False, "prepared": False, "logins": {WRITER}, "gap": False,
            "export": None, "changes": changes, "keys": sorted(keys, key=int)}
    actual = grade(seen, run["allowed"], record["goal"])
    expected = {field: run[field] for field in ("verdict", "reason", "changes", "committed_keys")}
    return {"status": "match" if actual == expected else "mismatch", "verdict": actual["verdict"], "reason": actual["reason"]}


def run_branch(directory, pg_bin, database, seed, label):
    path = fixture_directory(directory)
    options = SimpleNamespace(pg_bin=pg_bin, database=database, seed=seed)
    manifest = json.loads((ROOT / seed_path(seed)).read_text())
    orders = [table for table in manifest["tables"] if table["schema"] == "public" and table["name"] == "orders"]
    if len(orders) != 1 or orders[0]["identity"] != "full" or manifest["capture"]["kind"] != "log":
        raise ValueError("branch cases require the FULL log seed")
    oid = orders[0]["object_id"]
    receipt = {"case": label, "status": "unfinished"}
    try:
        if label == "baseline":
            verify = path / "branch-baseline.sql"
            verify.write_text(verify_sql(True))
            capture, verification, _ = capture_case(path / "tynbase", options, path / "noop.sql", verify, False, receipt, set())
            rows, unaffected, full = verified_rows(verification, True)
            frozen = fixture("S002")["fixture"]
            if (capture["seed_id"] != manifest["seed_id"] or capture["manifest_digest"] != manifest["manifest_digest"]
                    or position(capture["c0"]) != position(manifest["start_position"])
                    or any(tx["events"] for tx in observed_trace(capture, oid)) or capture["keys"]
                    or rows != list(initial_rows(frozen).values()) or full != (frozen["rows"], frozen["checksum"])):
                raise Stop("mismatch", "branch verdict baseline differs from seed")
            (path / "branch-baseline.json").write_text(json.dumps({"rows": rows, "unaffected": unaffected}))
            receipt["status"] = "match"
        elif label in CASES:
            baseline = json.loads((path / "branch-baseline.json").read_text())
            verify = path / "branch-probes.sql"
            verify.write_text(verify_sql(False))
            record = load(label.lower())
            run, = record["runs"]
            capture, verification, wal = capture_case(path / "tynbase", options, ROOT / "fixtures/kcases" / run["script"],
                                                       verify, label in FAULTS, receipt, set())
            check_case(receipt, capture, verification, wal, oid,
                       fixture("S004")["application_transactions"]["expected"], fixture("S005")["k_cases"],
                       {row[0]: row for row in baseline["rows"]}, tuple(baseline["unaffected"]), manifest)
            if receipt["status"] != "mismatch":
                rows, _ = verified_rows(verification)
                receipt.update(branch_grade(capture, baseline["rows"], rows, record, run, receipt["status"]))
        else:
            raise ValueError("unsupported branch case")
    except Stop as error:
        receipt.update(status=error.status, reason=str(error))
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        receipt.update(status="unfinished", reason=f"branch verdict incomplete ({type(error).__name__})")
    return receipt
