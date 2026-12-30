#!/usr/bin/env python3
"""Run S004/S005 K-case capture and reduction checks on the measured host.

The unmeasured correctness checks can run together on H1 or H1-S. For S004,
--correctness-only runs them on any ZFS host with the pinned versions, and
--postgres runs the checks that need only PostgreSQL. Other acceptance checks
remain pending until their own evidence exists.
"""

import argparse
from contextlib import nullcontext
from collections import Counter
import hashlib
import json
import os
import platform
import re
import signal
import stat
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

from accept import (EXIT, REDUCED_MARK, REHEARSAL_MARK, ROOT, SMALL_HOSTS, Stop, seal, small_host_size,
                    earlier_build_refusal, verify_seed_manifest)
from accept_s002 import clean_head, measured_versions, release_build, stop_group
from accept_s003 import TIMINGS, attempt_path, checked, recorded_dataset, seed_path, seed_receipt, write
from generate import CHECKSUM

CASES = [f"K{n:02}" for n in (*range(1, 15), 19)]
FAULTS = {"K13", "K14"}
MAX_EVIDENCE = 64 * 1024 * 1024


def fixture(step):
    return json.loads((ROOT / "tests/cases" / step / "expected.json").read_text())


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def initial_rows(frozen):
    return {str(key): [str(key), None if status is None else str(status),
                       hashlib.sha512(f"{frozen['seed']}:{key}".encode()).hexdigest()]
            for key, status in ((7, 0), (8, 0), (9, None))}


def full_trace(projected, initial):
    """Expand the frozen S004 projections using the frozen fixture pad rule."""
    rows = dict(initial)
    transactions = []
    touched = set()
    for transaction in projected:
        events = []
        for operation, *images in transaction:
            old = None
            if operation in ("update", "delete"):
                prior = images[0]
                old = rows.pop(str(prior[0]))
                assert old[1] == (None if prior[1] is None else str(prior[1]))
                touched.add(old[0])
            new = None
            if operation in ("update", "insert"):
                key, status = images[-1]
                new = [str(key), None if status is None else str(status), old[2] if old else "x"]
                assert new[0] not in rows
                rows[new[0]] = new
                touched.add(new[0])
            events.append([operation, *([old] if old else []), *([new] if new else [])])
        transactions.append(events)
    return transactions, rows, touched


def position(text):
    if not isinstance(text, str) or not re.fullmatch(r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}", text):
        raise ValueError("invalid WAL position")
    high, low = (int(value, 16) for value in text.split("/"))
    return high << 32 | low


def observed_trace(capture, oid):
    """Require complete ordered transactions and exact FULL row image metadata."""
    transactions = []
    current = None
    prior_end = position(capture["c0"])
    relation = False
    xids = set()
    for frame in capture["frames"]:
        kind = frame["kind"]
        if kind == "begin":
            xid = frame["xid"]
            if current is not None or type(xid) is not int or not 0 < xid < 2**32 or xid in xids:
                raise ValueError("invalid begin frame")
            xids.add(xid)
            current = {"xid": xid, "final": position(frame["final_lsn"]), "events": [], "messages": 0}
        elif kind == "commit":
            start, end = position(frame["commit_lsn"]), position(frame["end_lsn"])
            if current is None or start != current["final"] or not prior_end <= start < end:
                raise ValueError("invalid commit frame")
            current["commit"] = start
            transactions.append(current)
            current = None
            prior_end = end
        elif current is None:
            raise ValueError("frame outside transaction")
        elif kind == "relation":
            columns = [(c["name"], c["type_oid"]) for c in frame["columns"]]
            if (frame["oid"] != oid or frame["schema"] != "public" or frame["name"] != "orders"
                    or frame["identity"] != "Full" or columns != [("id", 20), ("status", 23), ("pad", 25)]):
                raise ValueError("relation metadata differs from the FULL fixture")
            relation = True
        elif kind == "message":
            if frame["transactional"] is not True or frame["prefix"] != "tyn":
                raise ValueError("unexpected logical message")
            current["messages"] += 1
        elif kind in ("insert", "update", "delete"):
            if not relation or frame["relation"] != oid:
                raise ValueError("row without matching relation metadata")
            event = [kind]
            if kind != "insert":
                event.append(frame["old"]["row"])
            if kind != "delete":
                event.append(frame["new"])
            current["events"].append(event)
        else:
            raise ValueError("unexpected capture frame")
    if (current is not None or len(transactions) < 2 or prior_end != position(capture["seal_end"])
            or transactions[0]["messages"] != 1 or transactions[-1]["messages"] != 1
            or transactions[0]["events"] or transactions[-1]["events"]
            or any(tx["messages"] for tx in transactions[1:-1])):
        raise ValueError("capture boundaries incomplete")
    return transactions


def key_bytes(key):
    text = key.encode()
    return ((20).to_bytes(4, "big") + len(text).to_bytes(4, "big") + text).hex()


def projection(row):
    return "absent" if row is None else "null" if row[1] is None else f"int4:{row[1]}"


def reduce_matches(capture, oid, initial, final, touched, expected):
    expected_keys = {key_bytes(key): (initial.get(key), final.get(key)) for key in touched}
    observed = {}
    for state in capture["keys"]:
        key = state["key"]
        if state["relation"] != oid or key in observed:
            return False
        observed[key] = (state["first"], state["last"])
    if observed != expected_keys:
        return False
    facts = {"differences": {}, "touched": [], "unchanged_touched": []}
    for key in sorted(touched, key=int):
        first, last = observed[key_bytes(key)]
        facts["touched"].append(key)
        if first == last:
            facts["unchanged_touched"].append(key)
        else:
            facts["differences"][key] = [projection(first), projection(last)]
    for name, keys in (("differences", facts["differences"]), ("touched", facts["touched"]),
                       ("unchanged_touched", facts["unchanged_touched"])):
        actual = [(entry["relation"], entry["key"]) for entry in capture[name]]
        if sorted(actual) != sorted((oid, key_bytes(key)) for key in keys):
            return False
    return facts == expected


# No rmgr filter: commit/abort records and the preceding-record chain are evidence.
WAL_HEADER = re.compile(
    r"^rmgr:\s+(?P<rmgr>\S+)\s+len\s+\(rec/tot\):\s*\d+\s*/\s*\d+,\s*"
    r"tx:\s*(?P<xid>\d+),\s*lsn:\s*(?P<lsn>[0-9A-Fa-f]+/[0-9A-Fa-f]+),\s*"
    r"prev\s+(?P<prev>[0-9A-Fa-f]+/[0-9A-Fa-f]+),\s*desc:\s*(?P<desc>.*)"
)
BLOCK = re.compile(r"blkref #\d+: rel (\d+/\d+/\d+)\b")


def wal_records(text):
    records = []
    for line in text.splitlines():
        if not records and re.fullmatch(r"first record is after [0-9A-Fa-f]+/[0-9A-Fa-f]+, at [0-9A-Fa-f]+/[0-9A-Fa-f]+, skipping over \d+ bytes?", line):
            # The previous-record pointer below proves no record was skipped within C0.
            continue
        match = WAL_HEADER.match(line)
        if match:
            record = match.groupdict()
            record.update(xid=int(record["xid"]), lsn=position(record["lsn"]), prev=position(record["prev"]))
            if records and (record["prev"] != records[-1]["lsn"] or record["lsn"] <= record["prev"]):
                raise ValueError("WAL record chain is incomplete")
            records.append(record)
        elif records and line.startswith((" ", "\t")):
            records[-1]["desc"] += " " + line.strip()
        else:
            raise ValueError("unrecognized pg_waldump output")
    if not records:
        raise ValueError("no WAL records")
    return records


def wal_counts(text, locator, transactions, c0):
    """Count row changes by final committed XID, including committed subxids."""
    if not re.fullmatch(r"\d+/\d+/\d+", locator):
        raise ValueError("invalid application relation locator")
    records = wal_records(text)
    if (records[0]["prev"] >= position(c0) or records[0]["lsn"] < position(c0)
            or records[-1]["lsn"] != transactions[-1]["commit"]):
        raise ValueError("WAL window does not end at SEAL commit")
    committed, commits, aborted = {}, {}, set()
    writes = []
    images = 0
    for record in records:
        desc, xid, manager = record["desc"], record["xid"], record["rmgr"]
        operation = desc.split()[0].removesuffix("+INIT")
        if manager == "Transaction" and operation in ("COMMIT", "ABORT"):
            subxacts = re.search(r"\bsubxacts:\s*(\d+(?:\s+\d+)*)", desc)
            if "subxacts:" in desc and subxacts is None:
                raise ValueError("unrecognized subtransaction list")
            xids = [xid] + ([int(s) for s in subxacts[1].split()] if subxacts else [])
            if operation == "COMMIT":
                if any(child in committed or child in aborted for child in xids):
                    raise ValueError("ambiguous committed subtransaction")
                committed.update(dict.fromkeys(xids, xid))
                commits[xid] = record["lsn"]
            else:
                if any(child in committed for child in xids):
                    raise ValueError("WAL reports both commit and abort")
                aborted.update(xids)
        blocks = list(BLOCK.finditer(desc))
        # --bkp-details prints full page images against individual block references.
        app_blocks = [(block, blocks[i + 1].start() if i + 1 < len(blocks) else len(desc))
                      for i, block in enumerate(blocks) if block[1] == locator]
        images += sum(bool(re.search(r"\b(?:FPW|FPI)\b", desc[block.end():end])) for block, end in app_blocks)
        if not app_blocks or manager not in ("Heap", "Heap2"):
            continue
        if manager == "Heap" and operation in ("INSERT", "UPDATE", "HOT_UPDATE", "DELETE"):
            flags = re.search(r"\bflags: 0x([0-9A-Fa-f]+)", desc)
            if operation in ("INSERT", "DELETE"):
                # K cases have no speculative insertion race. A speculative insert or its
                # super-delete requires confirmation tracking before it can be counted.
                mask = 4 if operation == "INSERT" else 8
                if flags is None or int(flags[1], 16) & mask:
                    raise ValueError("unsupported speculative or unclassified heap write")
            writes.append((xid, "update" if operation == "HOT_UPDATE" else operation.lower(), 1))
        elif manager == "Heap2" and operation == "MULTI_INSERT":
            count = re.search(r"\bntuples:\s*(\d+)", desc)
            if count is None or int(count[1]) < 1:
                raise ValueError("multi-insert row count missing")
            writes.append((xid, "insert", int(count[1])))
        elif operation not in ("LOCK", "LOCK_UPDATED", "HEAP_CONFIRM", "VISIBLE", "FREEZE_PAGE",
                               "PRUNE", "PRUNE_ON_ACCESS", "PRUNE_VACUUM_SCAN", "PRUNE_VACUUM_CLEANUP"):
            raise ValueError("unsupported application heap WAL record")
    if any(commits.get(tx["xid"]) != tx["commit"] for tx in transactions):
        raise ValueError("decoded commits missing from WAL")
    actual = {}
    for xid, operation, count in writes:
        if xid in committed:
            actual.setdefault(committed[xid], Counter())[operation] += count
        elif xid not in aborted:
            raise ValueError("application WAL write has no commit or abort witness")
    expected = {tx["xid"]: Counter(event[0] for event in tx["events"]) for tx in transactions if tx["events"]}
    return actual == expected, {"committed_row_counts": actual, "full_page_images": images}


def verify_sql(baseline):
    probes = "SELECT coalesce(jsonb_agg(jsonb_build_array(id::text,status::text,pad) ORDER BY id),'[]') FROM public.orders WHERE id IN (7,8,9,10);\n"
    unaffected = ("SELECT count(*) FROM public.orders WHERE id NOT IN (7,8,9,10);\n"
                  + CHECKSUM.replace("FROM orders;", "FROM public.orders WHERE id NOT IN (7,8,9,10);"))
    return probes + unaffected + ("SELECT count(*) FROM public.orders;\n" + CHECKSUM if baseline else "")


def verified_rows(text, baseline=False):
    lines = text.splitlines()
    if len(lines) != (5 if baseline else 3) or not re.fullmatch(r"\d+", lines[1]) or not re.fullmatch(r"[0-9a-f]{64}", lines[2]):
        raise ValueError("independent verification incomplete")
    rows = json.loads(lines[0])
    if not isinstance(rows, list):
        raise ValueError("invalid verification rows")
    if baseline:
        if not re.fullmatch(r"\d+", lines[3]) or not re.fullmatch(r"[0-9a-f]{64}", lines[4]):
            raise ValueError("seed checksum incomplete")
        return rows, (int(lines[1]), lines[2]), (int(lines[3]), lines[4])
    return rows, (int(lines[1]), lines[2])


def private_read(path):
    info = path.stat(follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_size > MAX_EVIDENCE:
        raise ValueError("private artifact unavailable")
    return path.read_text()


def transcript_text(path):
    try:
        with path.open("rb") as handle:
            return handle.read(65536).decode("utf-8", errors="replace")
    except OSError:
        return ""


def run_command(command, env=None, timeout=480, transcript=None):
    # Keep the controller's attempt record even if a signal interrupts waiting or pipe EOF never arrives.
    context = tempfile.TemporaryDirectory(prefix="tyn-capture-") if transcript is None else nullcontext(transcript)
    with context as folder:
        stdout, stderr = Path(folder) / "stdout.log", Path(folder) / "stderr.log"
        with stdout.open("xb") as out, stderr.open("xb") as err:
            process = subprocess.Popen(command, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                                       stdout=out, stderr=err, start_new_session=True)
            status = EXIT["unfinished"]
            try:
                status = process.wait(timeout=timeout)
            except (subprocess.TimeoutExpired, KeyboardInterrupt, SystemExit):
                pass
            finally:
                stop_group(process)
        if max(stdout.stat().st_size, stderr.stat().st_size) > 65536:
            status = EXIT["unfinished"]
        return status, transcript_text(stdout), transcript_text(stderr)


def recovery_receipt(receipt, output="", errors=""):
    """Recover a named attempt before interpreting success events or making cleanup claims."""
    recovery = receipt.setdefault("recovery", {"status": "unidentified"})
    recovery["action"] = ("On the measured host inspect the private transcript and exact attempt record; "
                          "verify the local attempt property, seed origin, PID and socket before guarded teardown.")
    recorded = re.findall(r"^attempt ([0-9a-f]{32}) dataset ([a-zA-Z0-9_.-]+/workers/[0-9a-f]{32}) ", errors, re.M)
    identities = {(attempt, dataset) for attempt, dataset in recorded if dataset.endswith("/" + attempt)}
    candidates = set()
    if receipt.get("attempt"):
        candidates.add(receipt["attempt"])
    for line in output.splitlines():
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            continue
        if isinstance(event, dict) and event.get("event") in ("ready", "cloned"):
            attempt = event.get("attempt")
            if isinstance(attempt, str) and re.fullmatch(r"[0-9a-f]{32}", attempt):
                candidates.add(attempt)
    if len(identities) == 1:
        attempt, dataset = next(iter(identities))
        recovery.update(dataset=dataset, status="required")
        if candidates - {attempt}:
            recovery["identity_conflict"] = True
        candidates = {attempt}
    if len(identities) > 1 or len(candidates) != 1:
        recovery["status"] = "unidentified"
        return None
    attempt = next(iter(candidates))
    if not re.fullmatch(r"[0-9a-f]{32}", attempt):
        return None
    receipt["attempt"] = attempt
    recovery.update(status="required", attempt_record=f"/tmp/tyn-cell-{attempt}/attempt",
                    socket_directory=f"/tmp/tyn-cell-{attempt}/socket")
    try:
        directory = attempt_path(attempt)
        dataset = recorded_dataset(directory, attempt)
        if recovery.get("dataset", dataset) != dataset:
            recovery["identity_conflict"] = True
            return None
        recovery["dataset"] = dataset
        present = checked("sudo", "-n", "zfs", "list", "-H", "-r", "-o", "name", dataset.rsplit("/", 1)[0]).splitlines()
        socket = directory / "socket"
        socket_entries = ("unconfirmed" if socket.is_symlink() or (socket.exists() and not socket.is_dir())
                          else sum(1 for _ in socket.glob(".s.PGSQL.*")))
        receipt["cleanup"] = {"dataset_present": dataset in present, "socket_entries": socket_entries}
        if (not recovery.get("identity_conflict") and not receipt["cleanup"]["dataset_present"]
                and socket_entries == 0):
            recovery["status"] = "confirmed_clean"
            recovery.pop("action", None)
        return directory
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return None


def supports_capture(binary):
    code, output, errors = run_command([binary, "cell", "capture"], timeout=15)
    return code == 2 and "tynbase cell capture --seed" in output + errors


def capture_case(binary, options, script, verify, timed, receipt, seen, diagnostic=None):
    command = [binary, "cell", *(["drill", diagnostic] if diagnostic else ["capture"]),
               "--seed", options.seed, "--script", script, "--verify", verify]
    if timed:
        command += ["--timeout-ms", "5000"]
    env = {**os.environ, "PGDATABASE": options.database, "TYN_PG_BIN": options.pg_bin}
    transcript = Path(receipt["transcript_directory"]) if "transcript_directory" in receipt else Path(tempfile.mkdtemp(prefix="capture-", dir=binary.parent))
    info = transcript.stat(follow_symlinks=False)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("capture transcript directory is not private")
    receipt["transcript_directory"] = str(transcript)
    try:
        code, output, errors = run_command(command, env, transcript=transcript)
    except BaseException:
        recovery_receipt(receipt, transcript_text(transcript / "stdout.log"), transcript_text(transcript / "stderr.log"))
        raise
    receipt["exit_code"] = code
    directory = recovery_receipt(receipt, output, errors)
    attempt = receipt.get("attempt")
    if attempt is not None:
        if attempt in seen:
            raise Stop("mismatch", "duplicate attempt")
        seen.add(attempt)
    if directory is None or receipt["recovery"]["status"] != "confirmed_clean":
        raise Stop("unfinished", "attempt cleanup requires measured-host recovery")
    events = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    ready = events[0] if events and isinstance(events[0], dict) and events[0].get("event") == "ready" else None
    if (code or ready is None or receipt["recovery"].get("identity_conflict") or ready.get("attempt") != attempt
            or type(ready.get("port")) is not int or not 49152 <= ready["port"] <= 65535
            or len(events) != 2 or not isinstance(events[1], dict) or events[1].get("attempt") != attempt
            or any(type(events[1].get(key)) is not int or events[1][key] < 0 for key in TIMINGS)):
        raise ValueError("capture did not complete")
    evidence = directory / "evidence"
    info = evidence.stat(follow_symlinks=False)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("evidence directory is not private")
    raw = private_read(evidence / "capture.json")
    capture = json.loads(raw)
    receipt["capture_sha256"] = hashlib.sha256(raw.encode()).hexdigest()
    if (capture["format"] != "tyn-capture/1" or capture["attempt"] != attempt
            or capture["script_status"] != ("client_timeout" if timed else "completed")):
        raise ValueError("capture receipt differs from the requested trial")
    decoded_us = capture.get("submission_to_decoded_us")
    if type(decoded_us) is int and decoded_us > 0:
        receipt["submission_to_decoded_us"] = decoded_us
    verification = private_read(directory / "verify.log")
    receipt["verification_sha256"] = hashlib.sha256(verification.encode()).hexdigest()
    wal = None
    if capture["wal_status"] == "captured":
        try:
            wal = private_read(evidence / "wal.txt")
            receipt["wal_sha256"] = hashlib.sha256(wal.encode()).hexdigest()
        except (OSError, UnicodeError, ValueError):
            pass
    return capture, verification, wal


def check_case(receipt, capture, verification, wal, oid, traces, reduced, initial, baseline, seed):
    label = receipt["case"]
    if (capture["seed_id"] != seed["seed_id"] or capture["manifest_digest"] != seed["manifest_digest"]
            or position(capture["c0"]) != position(seed["start_position"])):
        raise ValueError("capture belongs to another seed")
    transactions = observed_trace(capture, oid)
    expected, final, touched = full_trace(traces[label], initial)
    receipt["capture"] = "match" if [tx["events"] for tx in transactions if tx["events"]] == expected else "mismatch"
    receipt["reducer"] = "match" if reduce_matches(capture, oid, initial, final, touched, reduced[label]) else "mismatch"
    rows, unaffected = verified_rows(verification)
    receipt["final_rows"] = "match" if rows == list(final[key] for key in sorted(final, key=int)) and unaffected == baseline else "mismatch"
    receipt["wal"] = "pending"
    receipt["wal_reason"] = "WAL export unavailable"
    if wal is not None:
        try:
            locators = [entry["locator"] for entry in capture["wal_relations"] if int(entry["oid"]) == oid]
            if len(locators) != 1:
                raise ValueError("application WAL locator absent")
            matches, counts = wal_counts(wal, locators[0], transactions, capture["c0"])
            receipt.update(wal="match" if matches else "mismatch", wal_counts=counts)
            receipt.pop("wal_reason")
        except (ValueError, TypeError, IndexError, KeyError):
            receipt["wal_reason"] = "WAL record format or transaction coverage incomplete"
    checks = [receipt[name] for name in ("capture", "reducer", "final_rows", "wal")]
    receipt["status"] = "mismatch" if "mismatch" in checks else "pending" if "pending" in checks else "match"


def step_status(cases, pending):
    states = [case["status"] for case in cases]
    if "mismatch" in states:
        return "mismatch"
    if "unfinished" in states:
        return "unfinished"
    if len(states) != len(CASES) or "pending" in states or pending or any(s != "match" for s in states):
        return "inconclusive"
    return "match"


def correctness_facts(host, path):
    """The facts a correctness-only run records: its own name, or the given file exactly, marks and all."""
    if path is None:
        return f"{host}\n"
    facts = path.read_bytes().decode()
    if not facts.strip():
        raise ValueError("the host facts are empty")
    return facts


def main(args):
    parser = argparse.ArgumentParser(prog="ci/run accept", allow_abbrev=False)
    parser.add_argument("step", choices=["S004", "S005"])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--host", choices=["H1", *SMALL_HOSTS])
    mode.add_argument("--correctness-only", action="store_true", help="any ZFS host with the pinned versions and dataset settings; no timing")
    mode.add_argument("--postgres", action="store_true", help="the checks that need only PostgreSQL; no ZFS")
    parser.add_argument("--host-facts", type=Path)
    parser.add_argument("--pg-bin", default="/usr/lib/postgresql/18/bin")
    parser.add_argument("--seed")
    parser.add_argument("--database", default="tyn_orders")
    parser.add_argument("--s003-receipt", type=Path, help="sealed same-revision S003 cases.json containing stock-oracle teardown evidence")
    parser.add_argument("--previous-sha", help="the build from before this step, for its reruns after undo")
    options = parser.parse_args(args)
    if options.postgres and options.step != "S004":
        parser.error("--postgres here is for S004; S005 has ci/accept_s005.py")
    if not options.postgres and options.seed is None:
        parser.error("--seed is required")
    if options.host and options.host_facts is None:
        parser.error("--host requires --host-facts")
    if options.previous_sha and not re.fullmatch(r"[0-9a-f]{40}", options.previous_sha):
        parser.error("--previous-sha must be a full commit ID")
    refusal = options.previous_sha and earlier_build_refusal(options.previous_sha, options.step)
    if refusal:
        parser.error(refusal)
    if options.postgres:
        from accept_s004_drills import postgres_run
        return postgres_run(options)
    if not re.fullmatch(r"[a-zA-Z0-9_]+", options.database):
        parser.error("--database must be a plain database name")
    try:
        if platform.system() != "Linux":
            raise ValueError("requires a measured Linux ZFS host")
        if options.correctness_only:
            cpus, memory = os.cpu_count(), os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
            options.host = f"correctness-only-{cpus}vcpu-{memory // 2**30}GiB"
            facts = correctness_facts(options.host, options.host_facts)
        else:
            facts = options.host_facts.read_text()
            if not facts.strip() or REHEARSAL_MARK in facts or (options.host == "H1" and REDUCED_MARK in facts):
                raise ValueError("host facts do not describe the selected measurement host")
            if options.host in SMALL_HOSTS and (REDUCED_MARK not in facts or not small_host_size(facts, options.host)):
                raise ValueError("a small measured host requires reduced setup and measured host resources")
        path = seed_path(options.seed)
        head = clean_head(path)
        verify_seed_manifest(ROOT / path)
        manifest = json.loads((ROOT / path).read_text())
        orders = [table for table in manifest["tables"] if table["schema"] == "public" and table["name"] == "orders"]
        if manifest["capture"]["kind"] != "log" or len(orders) != 1 or orders[0]["identity"] != "full" or orders[0]["key_columns"] != ["id"]:
            raise ValueError("requires the S002 FULL log seed")
        oid = orders[0]["object_id"]
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"accept {options.step}: invalid host or seed inputs ({type(error).__name__})", file=sys.stderr)
        return EXIT["usage"]

    run_id = uuid.uuid4().hex
    folder = ROOT / "tests/results" / options.step / run_id
    folder.mkdir(parents=True, mode=0o700)
    directory = Path("/tmp") / f"tyn-s004-{run_id}"
    directory.mkdir(mode=0o700)
    (directory / "host-facts.txt").write_text(facts)
    if options.correctness_only and options.host_facts is not None:
        (folder / "host-facts.txt").write_bytes(facts.encode())  # sealed with the result
    receipts = [{"case": label, "status": "pending"} for label in CASES]
    from accept_s004_checks import (FUTURE, LATER, check_status, conditions, not_measured, pending_checks, prior_stock_receipt, two_verdicts,
                                    run_all_cuts, run_capture_crash, run_components, run_conformance, run_g04,
                                    run_quota_fault, run_read_fault, run_reducer_undo, run_wal_bytes)
    from accept_s004_drills import (attempt, run_after_undo, run_capture_off,
                                    run_trigger_controls, run_wide_row)
    checks = conditions(options.step)
    result = {"step": options.step, "host": options.host, "sha": head, "run_id": run_id,
              "host_facts_sha256": hashlib.sha256(facts.encode()).hexdigest(),
              "cases": receipts, "conditions": checks, "pending_checks": pending_checks(checks), "status": "unfinished",
              "not_measured": not_measured(options.step)}
    if options.step == "S005":
        result["future_cases"] = {case: {"status": "pending", "due_step": when} for case, when in FUTURE.items()}
        result["future_checks"] = LATER
    status = "unfinished"
    failed = complete = False
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT["unfinished"]))
    try:
        result["versions"] = measured_versions(options.pg_bin, None if options.correctness_only else options.host)
        result["seed"] = seed_receipt(path)
        result["build"] = release_build(directory, head, path)
        binary = directory / "tynbase"
        if not supports_capture(binary):
            result["capture_cli"] = "pending"
            raise Stop("inconclusive", "capture CLI unavailable")
        expected_fixture = fixture("S002")["fixture"]
        traces = fixture("S004")["application_transactions"]["expected"]
        reduced = fixture("S005")["k_cases"]
        initial = initial_rows(expected_fixture)
        result["expected_sha256"] = {step: sha(ROOT / "tests/cases" / step / "expected.json") for step in ("S002", "S004", "S005")}
        seed_verify, verify, noop = (directory / name for name in ("seed.sql", "verify.sql", "noop.sql"))
        seed_verify.write_text(verify_sql(True))
        verify.write_text(verify_sql(False))
        noop.write_text("SELECT 1;\n")
        seen = set()
        baseline_receipt = {"status": "unfinished"}
        result["seed_check"] = baseline_receipt
        capture, verification, _ = capture_case(binary, options, noop, seed_verify, False, baseline_receipt, seen)
        rows, unaffected, full = verified_rows(verification, True)
        if (capture["seed_id"] != manifest["seed_id"] or capture["manifest_digest"] != manifest["manifest_digest"]
                or position(capture["c0"]) != position(manifest["start_position"]) or any(tx["events"] for tx in observed_trace(capture, oid))
                or any(capture[name] for name in ("keys", "differences", "touched", "unchanged_touched"))
                or rows != list(initial.values())
                or full != (expected_fixture["rows"], expected_fixture["checksum"])
                or unaffected[0] != full[0] - len(initial)):
            baseline_receipt["status"] = "mismatch"
            raise Stop("mismatch", "seed fixture differs from frozen expectation")
        baseline_receipt["status"] = "match"
        captures = {}
        for receipt in receipts:
            label = receipt["case"]
            receipt["status"] = "unfinished"
            capture, verification, wal = capture_case(binary, options, ROOT / "fixtures/kcases" / f"{label.lower()}.sql",
                                                      verify, label in FAULTS, receipt, seen)
            captures[label] = capture
            check_case(receipt, capture, verification, wal, oid, traces, reduced, initial, unaffected, manifest)
            write(folder / "cases.json", result)
        if options.correctness_only:
            for receipt in receipts:
                receipt.pop("submission_to_decoded_us", None)
        elif options.step == "S004":
            times = [receipt.get("submission_to_decoded_us") for receipt in receipts]
            if all(type(value) is int and value > 0 for value in times):
                checks["submission_to_decoded_output"] = {"status": "match", "cases": len(times),
                                                          "min_us": min(times), "max_us": max(times),
                                                          "clock": "measured cell CLI entry to verified decode return"}
        if options.s003_receipt is not None:
            try:
                checks["stock_oracle_regression"] = prior_stock_receipt(options.s003_receipt, head, options.host)
                if options.step == "S004":
                    checks["BM-01.c"] = {**checks["stock_oracle_regression"], "source": "stock_oracle_regression"}
            except (OSError, ValueError, KeyError, TypeError):
                checks["stock_oracle_regression"]["reason"] = "supplied S003 stock-oracle receipt is incomplete, unsealed or from a different revision/host class"
        version = result["build"]["rust"].split()[1]
        target = directory / "proof-target"
        run_conformance(directory, target, version, options.step, checks)
        diagnostic_dir = directory / "diagnostic-build"
        diagnostic_dir.mkdir(mode=0o700)
        result["diagnostic_build"] = release_build(diagnostic_dir, head, path, features=("tyn-cli/acceptance-drills",))
        diagnostic = diagnostic_dir / "tynbase"
        if options.step == "S004":
            for mode, label in (("warning", "live_server_warning"), ("publication", "live_publication_warning"),
                                ("unknown", "live_unknown_record"), ("nonce", "live_marker_nonce"),
                                ("host", "live_marker_host"), ("pool", "live_marker_pool"),
                                ("attempt", "live_marker_attempt"), ("epoch", "live_marker_epoch"),
                                ("remove-seal", "live_marker_missing"), ("misorder", "live_marker_order")):
                run_read_fault(binary, options, directory, verify, seen, mode, checks[label])
                write(folder / "cases.json", result)
            drills = folder / "drills"
            drills.mkdir(mode=0o700)
            attempt(checks["quota_during_read"], lambda: run_quota_fault(
                binary, options, directory, verify, seen, checks["quota_during_read"], drills,
                {name: manifest[name] for name in ("seed_id", "manifest_digest")}, full[0],
                checks["million_row_resources"]))
            write(folder / "cases.json", result)
            run_wide_row(binary, options, directory, seen, checks["wide_row_lose_case"])
            write(folder / "cases.json", result)
            run_trigger_controls(binary, options, directory, drills, checks["trigger_controls"])
            write(folder / "cases.json", result)
            run_capture_off(binary, options, directory, drills, checks["capture_off_undo"])
            write(folder / "cases.json", result)
            run_after_undo(options, directory, drills, head, options.previous_sha, checks["earlier_build_rerun"])
            write(folder / "cases.json", result)
            run_all_cuts(binary, options, directory, verify, seen, checks["live_message_boundary_cuts"])
            write(folder / "cases.json", result)
            run_wal_bytes(options, directory, checks["BM-02.c"])
            write(folder / "cases.json", result)
            run_capture_crash(diagnostic, options, directory, oid, initial, unaffected, manifest, traces["K01"],
                              checks["crash_before_seal"])
            write(folder / "cases.json", result)
        else:
            run_g04(binary, options, verify, seen, oid, initial, unaffected, manifest, checks["G04_log"])
            write(folder / "cases.json", result)
            run_reducer_undo(diagnostic, options, verify, seen, oid, initial, unaffected, manifest, traces, checks["reducer_undo"])
            write(folder / "cases.json", result)
            drills = folder / "drills"
            drills.mkdir(mode=0o700)
            run_after_undo(options, directory, drills, head, options.previous_sha, checks["earlier_build_rerun"])
            write(folder / "cases.json", result)
            from accept_s005 import case_script, run_ledger_parity
            run_ledger_parity(diagnostic, options, directory / "ledger-parity", captures,
                              lambda: capture_case(diagnostic, options, case_script("G04"), verify, False, {}, seen)[0],
                              oid, checks["capture_mode_parity"])
            write(folder / "cases.json", result)
            if not options.correctness_only:  # the replays yield timings and are judged with them
                bench = ROOT / "bench/results/S005" / run_id
                run_components(directory, target, version, checks, bench, head, options.host, run_id)
        if clean_head(path) != head or sha(ROOT / path) != result["seed"]["file_sha256"]:
            raise Stop("mismatch", "revision or seed manifest changed during run")
        status = check_status(receipts, checks)
        complete = True
    except Stop as error:
        status = error.status
        failed = status == "mismatch"
        result["reason"] = str(error)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, AssertionError, subprocess.SubprocessError, SystemExit, KeyboardInterrupt) as error:
        result["reason"] = f"incomplete run ({type(error).__name__})"
    finally:
        # A mismatch once found stays, whatever a later step raised.
        if any(entry["status"] == "mismatch" for entry in (*receipts, *checks.values())):
            status, failed = "mismatch", True
        result["status"] = status
        result["pending_checks"] = pending_checks(checks)
        if options.correctness_only:  # no time of this run can reach a verdict or a baseline
            for receipt in receipts:
                receipt.pop("submission_to_decoded_us", None)
        judged = two_verdicts(receipts, checks, failed, complete)
        result.update(judged)
        write(folder / "cases.json", result)
        seal(folder)
    print(json.dumps({"status": status, **judged, "host": options.host, "results": str(folder)}))
    return EXIT[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
