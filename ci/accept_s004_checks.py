"""Additional measured-host S004/S005 checks, with explicit outstanding dependencies."""

import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import struct
import statistics
import math
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

from accept import ROOT, Stop, seal
from accept_s003 import attempt_path, checked, oracle_cleanup_complete, write
from accept_s004 import (capture_case, full_trace, observed_trace, position, projection, reduce_matches,
                         run_command, sha, transcript_text, verified_rows, verify_sql, wal_counts)

# The card's due conditions are distinct from cases due at later steps.
COMMON = {
    "stock_oracle_regression": "needs a sealed S003 stock-oracle receipt from this exact revision and host class",
    "BM-04.a": "requires a complete approved S003 timing comparison with the earlier-build baseline",
    "earlier_build_rerun": "requires the approved previous-build identity and K01/K02/K15 where due plus earlier budgets",
}
S004 = {
    "BM-01.c": "requires exact-revision stock oracle correct verdicts for all 20 K cases and zero false passes",
    "decoder_contract": "pinned host executable has not completed the parser conformance tests",
    "marker_contract": "pinned host executable has not completed the boundary and warning refusal tests",
    "live_server_warning": "server warning with otherwise complete committed boundaries has not been injected",
    "live_publication_warning": "missing-publication decoder warning with both boundaries has not been observed",
    "live_message_boundary_cuts": "live binary COPY has not been cut at every message boundary, including immediately before the SEAL commit",
    "live_unknown_record": "unknown message type has not been substituted in a complete live binary COPY",
    "live_marker_nonce": "SEAL nonce has not been substituted in a complete live binary COPY",
    "live_marker_host": "SEAL host boot binding has not been substituted in a complete live binary COPY",
    "live_marker_pool": "SEAL ZFS pool load GUID has not been substituted in a complete live binary COPY",
    "live_marker_attempt": "SEAL attempt identity has not been substituted in a complete live binary COPY",
    "live_marker_epoch": "SEAL postmaster start epoch has not been substituted in a complete live binary COPY",
    "live_marker_missing": "SEAL marker has not been removed from an otherwise complete live COPY",
    "live_marker_order": "the first and last marker kinds have not been swapped in a complete live COPY",
    "quota_during_read": "a read under a too small clone quota, with a control trial beside it, has not run",
    "crash_before_seal": "the test-only OPEN/acknowledged-commit crash and manual recovery diagnostic has not run",
    "after_undo_budget_reruns": "not measured: BM-04.a on the previous build after an undo",
    "trigger_controls": "needs the key, append and summary trigger seeds and the drill judge",
    "million_row_resources": "the million-row read has not run",
    "wide_row_lose_case": "needs the 1M by 2 KiB seed s004-wide",
    "BM-02.a": "only the 5% total ceiling applies at S004; the paired capture-off/log P1 run is not made by this runner",
    "BM-02.c": "the 16/40/100/400/1000-byte same-page updates have not been counted",
    "BM-02.e": "only the 5% total ceiling applies at S004; the paired capture-off/log mean and CPU run is not made by this runner",
    "five_mode_components": "requires off, log, key, append and summary trial provisioning plus commit, WAL and decode CPU counters",
    "submission_to_decoded_output": "the submission-to-decode receipt has not been collected from all 15 live cases",
    "capture_off_undo": "needs the capture-off seed s006-off and the drill judge",
}
S005 = {
    "after_undo_budget_reruns": "not measured: BM-02.a and BM-04.a on the previous build after an undo",
    "BM-01.c": "requires independently graded product verdicts for the 15 due K cases, including zero false passes",
    "reducer_contract": "pinned host executable has not exercised cut/reordered/TRUNCATE and TOAST/key-move refusal tests",
    "generated_histories": "100000 independent model histories must run in the pinned host executable",
    "G04_log": "live G04 log capture, independent table comparison and WAL counts have not run",
    "G04_ledger_negatives": "requires tuned trigger seeds and the actual replica-role/private-ledger integrity checks",
    "removed_first_image_check": "K02 has not been shown to fail with the first image taken on every change",
    "component_replay": "ten one-core replays per 100/10000/1000000-key and one-million-write single-key workload have not run",
    "BM-07.a": "requires the approved previous-build replay and deciding throughput interval",
    "BM-07.b": "requires the approved previous-build replay and deciding peak-memory interval",
    "BM-02.a": "requires the earlier capture-on/off P1 paired comparison at this revision",
    "capture_mode_parity": "requires the same live K/G04 facts and complete coverage from independently provisioned log and ledger seeds",
    "reducer_undo": "the test-only capture-only K01/K02 undo demonstration has not run",
}
# Conditions that yield only timing or resource timing numbers. Every other condition is a correctness check.
TIMING = {"BM-02.a", "BM-02.e", "BM-04.a", "BM-07.a", "BM-07.b", "component_replay", "five_mode_components",
          "after_undo_budget_reruns"}
# A time, but no budget of its own: it neither holds correctness open nor decides timing.
OBSERVED = "submission_to_decoded_output"
FUTURE = {"K15": "S007", "K16": "S010", "K17": "S011", "K18": "S008", "K20": "S010"}
# Checks of a later step, listed in an S005 report like the later K cases. They are not conditions, so they never match.
LATER = {"branch_policy_verdicts": {"status": "pending", "due_step": "S010",
                                    "reason": "writer exclusion is unproven until S010"}}
WORKLOADS = ("100", "10000", "1000000", "repeat")
REPLAYS = 10
# Room left to a clone while its log is read. The faulted script makes about 30 MB of frames, which must go to disk.
QUOTA_HEADROOM = 1024 * 1024
# The statement the quota judge fixes, byte for byte.
QUOTA_SCRIPT = ("UPDATE public.orders SET status = 3 WHERE id IN "
                "(SELECT id FROM public.orders ORDER BY id LIMIT 1000000);\n")
CONTROL_WAIT = 60
# The runner's own copy of the slot, byte for byte as the quota judge fixes it.
PEEK_COPY = (b"COPY (SELECT data FROM pg_logical_slot_peek_binary_changes('tyn_ev', NULL, NULL,\n"
             b"      'proto_version', '1', 'publication_names', 'tyn_all', 'messages', 'true')) TO STDOUT (FORMAT binary);\n")
FILL_CHUNKS = 2048  # 128 MB: far past the headroom, so reaching it means no quota holds


def conditions(step):
    requirements = {**COMMON, **(S004 if step == "S004" else S005)}
    return {name: {"status": "pending", "reason": reason} for name, reason in requirements.items()}


def not_measured(step):
    """The timing reruns after an undo, which the founder's decision of 27 December leaves owed."""
    return [(S004 if step == "S004" else S005)["after_undo_budget_reruns"]]


def check_status(cases, checks):
    from accept_s004 import step_status
    if any(check["status"] == "mismatch" for check in checks.values()):
        return "mismatch"
    if any(check["status"] == "unfinished" for check in checks.values()):
        return "unfinished"
    return step_status(cases, [name for name, entry in checks.items() if entry["status"] != "match"])


def two_verdicts(cases, checks, failed, complete):
    """Correctness from the cases and the correctness conditions; timing from the rest."""
    from accept import verdicts
    gap = {"match": "match", "mismatch": "mismatch"}
    correct = [gap.get(entry["status"], "pending")
               for entry in [*cases, *(check for name, check in checks.items() if name not in TIMING and name != OBSERVED)]]
    timed = [check for name, check in checks.items() if name in TIMING]
    ran = any(check["status"] != "pending" or "absolute_observation" in check for check in timed)
    return verdicts(correct + ["mismatch"] * failed + ["pending"] * (not complete),
                    [gap.get(check["status"], "inconclusive") for check in timed] if ran else [])


def pending_checks(checks):
    return [f"{name}: {entry.get('reason', entry['status'])}" for name, entry in checks.items() if entry["status"] != "match"]


def cargo_tool(version):
    return ["rustup", "run", version, "cargo"]


def cargo_env():
    return {key: val for key, val in os.environ.items() if not key.startswith(("RUSTC", "CARGO_BUILD_"))
            and key not in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS")}


def test_receipt(code, output, required):
    passed = re.findall(r"^test (\S+) \.\.\. ok$", output, re.M)
    return code == 0 and all(passed.count(name) == 1 for name in required)


def run_conformance(directory, target, version, step, checks):
    suites = [
        ("decoder_contract", "tyn-core", ["--lib", "pgoutput_decode::tests"],
         ("pgoutput_decode::tests::decodes_all_eight_records_in_source_order",
          "pgoutput_decode::tests::rejects_every_truncated_copy_and_an_uncommitted_transaction",
          "pgoutput_decode::tests::rejects_bad_copy_fields_unknown_tags_and_untrusted_lengths")),
        ("marker_contract", "tyn-cell", ["--lib", "evidence_reader::tests"],
         ("evidence_reader::tests::requires_both_committed_markers_and_uses_the_decoded_seal_end",
          "evidence_reader::tests::command_warning_and_overflow_withhold_output")),
    ] if step == "S004" else [
        ("reducer_contract", "tyn-core", ["--test", "reduce_cases"],
         ("a_large_value_follows_a_moved_key", "bad_streams_return_no_facts", "a_reverted_write_stays_touched",
          "generated_histories_match_a_full_table_model")),
    ]
    for name, package, selection, required in suites:
        transcript = directory / name
        transcript.mkdir(mode=0o700)
        entry = checks[name]
        entry.update(status="unfinished", transcript_directory=str(transcript))
        code, output, _ = run_command([*cargo_tool(version), "test", "--release", "--locked", "--offline",
                                       "-p", package, "--target-dir", target, *selection],
                                      cargo_env(), timeout=600, transcript=transcript)
        if not test_receipt(code, output, required):
            if any(f"test {name} ... FAILED" in output for name in required):
                entry["status"] = "mismatch"
            entry["reason"] = "named host conformance tests did not all finish successfully"
            return
        entry.update(status="match", tests=list(required), stdout_sha256=sha(transcript / "stdout.log"))
        entry.pop("reason", None)
        if step == "S005":
            checks["generated_histories"] = {"status": "match", "histories": 100000,
                                             "evidence": name, "test": required[-1],
                                             "source_sha256": sha(ROOT / "crates/tyn-core/tests/reduce_cases.rs")}


def check_g04(receipt, capture, verification, wal, oid, initial, unaffected, manifest, record):
    if (capture["seed_id"] != manifest["seed_id"] or capture["manifest_digest"] != manifest["manifest_digest"]
            or position(capture["c0"]) != position(manifest["start_position"])):
        raise ValueError("G04 belongs to a different seed")
    expected = record["transaction"]["expected"]
    if {key: projection(initial.get(key)) for key in record["seed"]} != record["seed"]:
        raise ValueError("G04 seed differs from the sealed fixture")
    final = {key: [key, None if status == "null" else status.removeprefix("int4:"), initial[key][2]]
             for key, status in expected["final"].items() if status != "absent"}
    transactions = observed_trace(capture, oid)
    application = [tx for tx in transactions if tx["events"]]
    trace_ok = (len(application) == 1 and len(application[0]["events"]) == expected["committed_row_changes"]
                and all(event[0] == "update" for event in application[0]["events"]))
    facts = {name: expected[name] for name in ("differences", "touched", "unchanged_touched")}
    reducer_ok = reduce_matches(capture, oid, initial, final, set(expected["touched"]), facts)
    rows, other = verified_rows(verification)
    final_ok = rows == [final[key] for key in sorted(final, key=int)] and other == unaffected
    receipt.update(trace="match" if trace_ok else "mismatch", reducer="match" if reducer_ok else "mismatch",
                   final_rows="match" if final_ok else "mismatch", verdict="UNKNOWN", wal="pending")
    if wal is not None:
        try:
            locator, = [entry["locator"] for entry in capture["wal_relations"] if int(entry["oid"]) == oid]
            equal, counts = wal_counts(wal, locator, transactions, capture["c0"])
            receipt.update(wal="match" if equal else "mismatch", wal_counts=counts)
        except (ValueError, TypeError, IndexError, KeyError):
            pass
    if "mismatch" in (receipt["trace"], receipt["reducer"], receipt["final_rows"], receipt["wal"]):
        receipt["status"] = "mismatch"
    elif receipt["wal"] == "match":
        receipt["status"] = "match"
    else:
        receipt.update(status="pending", reason="G04 WAL count or committed-transaction coverage unavailable")


def run_g04(binary, options, verify, seen, oid, initial, unaffected, manifest, receipt):
    path = ROOT / "fixtures/gcases/G04"
    record = json.loads((path / "expected.json").read_text())
    receipt.update(status="unfinished", case="G04", expected_sha256=sha(path / "expected.json"))
    capture, verification, wal = capture_case(binary, options, path / record["transaction"]["script"],
                                              verify, False, receipt, seen)
    check_g04(receipt, capture, verification, wal, oid, initial, unaffected, manifest, record)


def copy_rows(data):
    """Offsets and message tags only; private boundary payloads stay in memory."""
    if not data.startswith(b"PGCOPY\n\xff\r\n\x00") or len(data) < 21:
        raise ValueError("not a binary COPY")
    offset = 19 + struct.unpack_from(">I", data, 15)[0]
    rows = []
    while offset + 2 <= len(data):
        fields = struct.unpack_from(">h", data, offset)[0]
        if fields == -1 and offset + 2 == len(data):
            return rows
        if fields != 1 or offset + 6 > len(data):
            break
        size = struct.unpack_from(">i", data, offset + 2)[0]
        if size <= 0 or offset + 6 + size > len(data):
            break
        start = offset
        offset += 6 + size
        rows.append((start, offset, data[start + 6:offset]))
    raise ValueError("incomplete binary COPY")


def marker_payload(message):
    if not message.startswith(b"M\x01"):
        return None
    prefix, separator, body = message[10:].partition(b"\0")
    if prefix != b"tyn" or not separator or len(body) < 4:
        return None
    size = struct.unpack_from(">I", body)[0]
    if size != len(body) - 4:
        raise ValueError("incomplete logical marker")
    lines = body[4:].split(b"\n")
    if (len(lines) != 8 or lines[0] != b"tyn-marker/1" or lines[1] not in (b"OPEN", b"SEAL")
            or not re.fullmatch(rb"[0-9a-f]{32}", lines[2]) or lines[3] != b"1"
            or not re.fullmatch(rb"[0-9a-f]{64}", lines[4])):
        raise ValueError("invalid logical marker")
    return lines


def copied_updates(path, attempt):
    """The updates in the runner's own binary COPY of the slot, read row by row because it is large.

    Raises ValueError unless the copy is whole, starts with this attempt's OPEN, ends with its SEAL and
    changes rows only by update.
    """
    updates, outside, markers = 0, 0, []
    with open(path, "rb") as copy:
        header = copy.read(19)
        if len(header) != 19 or not header.startswith(b"PGCOPY\n\xff\r\n\x00"):
            raise ValueError("not a binary COPY")
        copy.read(struct.unpack_from(">I", header, 15)[0])
        while True:
            head = copy.read(2)
            if head == b"\xff\xff" and not copy.read(1):
                break
            size = copy.read(4)
            if head != b"\x00\x01" or len(size) != 4 or (length := struct.unpack(">i", size)[0]) <= 0:
                raise ValueError("incomplete binary COPY")
            message = copy.read(length)
            if len(message) != length or message[:1] in (b"I", b"D", b"T"):
                raise ValueError("incomplete binary COPY, or a change that is not an update")
            if message[:1] == b"U":
                updates += 1
                outside += len(markers) != 1
            lines = marker_payload(message) if message[:1] == b"M" else None
            if lines:
                markers.append((lines[1], lines[2]))
    if outside or markers != [(b"OPEN", attempt.encode()), (b"SEAL", attempt.encode())]:
        raise ValueError("the copy does not hold one OPEN and one SEAL of this attempt with every update between them")
    return updates


def marker_boundaries(rows):
    transactions, current = [], None
    for _, _, message in rows:
        if message[:1] == b"B":
            if current is not None:
                return False
            current = []
        elif message[:1] == b"C":
            if current is None:
                return False
            transactions.append(current)
            current = None
        elif current is None:
            return False
        elif message[:1] == b"M":
            payload = marker_payload(message)
            if payload is None:
                return False
            current.append(payload)
        elif message[:1] in (b"I", b"U", b"D", b"T"):
            current.append(None)
    if current is not None or len(transactions) < 2 or len(transactions[0]) != 1 or len(transactions[-1]) != 1:
        return False
    first, last = transactions[0][0], transactions[-1][0]
    return (first is not None and last is not None and first[1] == b"OPEN" and last[1] == b"SEAL"
            and first[2:] == last[2:] and all(all(event is None for event in tx) for tx in transactions[1:-1]))


def change_last_marker(output, rows, line_index):
    start, _, message = rows[-2]
    lines = marker_payload(message)
    if lines is None or lines[1] != b"SEAL":
        raise ValueError("last transaction lacks its marker")
    # Same length replacement, so the COPY and pgoutput lengths remain well formed.
    index = start + 6 + message.index(b"\0", 10) + 1 + 4 + sum(len(line) + 1 for line in lines[:line_index])
    byte = b"1" if output[index:index + 1] == b"0" else b"0"
    return output[:index] + byte + output[index + 1:]


def psql_fault(real, witness, mode, args):
    """A private operator wrapper; execute normal psql commands without any alteration."""
    if not any(args[index:index + 2] == ["-f", "-"] for index in range(len(args))):
        os.execv(real, [real, *args])
    sql = sys.stdin.buffer.read()
    read = b"pg_catalog.pg_logical_slot_peek_binary_changes("
    if sql.count(read) != 1:
        done = subprocess.run([real, *args], input=sql)
        return done.returncode
    if mode == "quota":
        return quota_read(real, Path(witness), args, sql)
    if mode == "measure":
        return measured_read(real, Path(witness), args, sql)
    if mode == "warning":
        sql = sql.replace(b"COPY (\n", b"DO $$ BEGIN RAISE WARNING 'tyn_s004_acceptance_warning'; END $$;\nCOPY (\n", 1)
    elif mode == "publication":
        sql = sql.replace(b"'publication_names', 'tyn_all'", b"'publication_names', 'tyn_s004_missing_publication'", 1)
    elif mode not in ("cut", "nonce", "host", "pool", "attempt", "epoch", "remove-seal", "misorder", "unknown") and not re.fullmatch(r"cut-\d+", mode):
        raise ValueError("unknown read fault")
    done = subprocess.run([real, *args], input=sql, capture_output=True, timeout=100)
    output = done.stdout
    evidence = {"mode": mode, "real_psql_exit": done.returncode,
                "warning": b"WARNING:" in done.stderr,
                "requested_warning": (b"tyn_s004_acceptance_warning" in done.stderr if mode == "warning"
                                      else b"tyn_s004_missing_publication" in done.stderr),
                "complete_copy": False, "committed_boundary_messages": False, "fault_applied": False}
    try:
        rows = copy_rows(output)
        evidence.update(complete_copy=True, committed_boundary_messages=marker_boundaries(rows), frames=len(rows))
        if evidence["committed_boundary_messages"] and rows[-1][2][:1] == b"C":
            if mode == "cut" or mode.startswith("cut-"):
                cut = len(rows) - 1 if mode == "cut" else int(mode.partition("-")[2])
                if 0 <= cut <= len(rows):
                    output = output[:rows[cut][0] if cut < len(rows) else rows[-1][1]]
                    evidence.update(fault_applied=True, cut_after_frames=cut)
            elif mode in ("nonce", "host", "pool", "attempt", "epoch"):
                output = change_last_marker(output, rows, {"attempt": 2, "nonce": 4, "host": 5, "pool": 6, "epoch": 7}[mode])
                evidence["fault_applied"] = not marker_boundaries(copy_rows(output))
            elif mode == "remove-seal":
                start, end, _ = rows[-2]
                output = output[:start] + output[end:]
                evidence["fault_applied"] = not marker_boundaries(copy_rows(output))
            elif mode == "misorder":
                first, last = rows[1], rows[-2]
                first_message = first[2].replace(b"tyn-marker/1\nOPEN\n", b"tyn-marker/1\nSEAL\n", 1)
                last_message = last[2].replace(b"tyn-marker/1\nSEAL\n", b"tyn-marker/1\nOPEN\n", 1)
                output = output[:first[0] + 6] + first_message + output[first[1]:last[0] + 6] + last_message + output[last[1]:]
                evidence["fault_applied"] = not marker_boundaries(copy_rows(output))
            elif mode == "unknown":
                relation = next((start for start, _, message in rows if message[:1] == b"R"), None)
                if relation is not None:
                    output = output[:relation + 6] + b"?" + output[relation + 7:]
                    evidence["fault_applied"] = True
            else:
                evidence["fault_applied"] = evidence["requested_warning"]
    except (ValueError, struct.error):
        pass
    Path(witness).write_text(json.dumps(evidence))
    sys.stdout.buffer.write(output)
    sys.stderr.buffer.write(done.stderr)
    return done.returncode


def clone_of(args):
    """The dataset of the trial this psql talks to. Line 2 of PostgreSQL's socket lock file is the data directory."""
    port, socket = args[args.index("-p") + 1], args[args.index("-h") + 1]
    data = (Path(socket) / f".s.PGSQL.{port}.lock").read_text().splitlines()[1]
    name, used, quota = checked("sudo", "-n", "zfs", "list", "-Hp", "-o", "name,used,quota", data).split()
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+/workers/[0-9a-f]{32}", name):
        raise ValueError("not a trial dataset")
    return name, int(used), "none" if quota == "0" else quota


def fill(path):
    """Write until the quota refuses. Returns the refusal's error name, or None if a write never failed."""
    try:
        with path.open("ab", buffering=0) as out:
            for _ in range(FILL_CHUNKS):
                out.write(os.urandom(64 * 1024))  # random, so compression frees nothing
                os.fsync(out.fileno())
    except OSError as error:
        if error.errno not in (errno.EDQUOT, errno.ENOSPC):
            raise
        return errno.errorcode[error.errno]
    return None


def full_state(dataset, filler):
    error = fill(filler)
    available = int(checked("sudo", "-n", "zfs", "list", "-Hp", "-o", "available", dataset).split()[0])
    return {"write_error": error, "available_bytes": available}


def quota_read(real, witness, args, sql):
    """Shrink this clone's quota, read, then keep the clone full while the runner's control trial runs."""
    applied, finished = witness.with_name("applied"), witness.with_name("control-done")
    # Did the script commit before the read ran out of space? Asked before the quota: the filled clone stops the
    # server, and the query itself may write WAL.
    query = witness.with_name("committed.sql")
    if query.is_file():
        answer = subprocess.run([real, *args], input=query.read_bytes(), capture_output=True, timeout=60)
        if answer.returncode == 0:
            witness.with_name("committed.txt").write_bytes(answer.stdout)
    # ZFS refuses a quota below what is written but not yet on disk, and the script has just written a million rows.
    subprocess.run([real, *args], input=b"CHECKPOINT;\n", capture_output=True, check=True, timeout=100)
    checked("sudo", "-n", "zpool", "sync", clone_of(args)[0].split("/")[0])
    name, used, before = clone_of(args)
    evidence = {"mode": "quota", "dataset": name, "quota_bytes": used + QUOTA_HEADROOM}
    checked("sudo", "-n", "zfs", "set", f"quota={used + QUOTA_HEADROOM}", name)
    port, socket = args[args.index("-p") + 1], args[args.index("-h") + 1]
    filler = Path((Path(socket) / f".s.PGSQL.{port}.lock").read_text().splitlines()[1]) / "tyn_quota_fill"
    try:
        done = subprocess.run([real, *args], input=sql, capture_output=True, timeout=100)
        # The server removes its temporary files when the read fails, so the clone is filled again and kept full.
        evidence["full_before_control"] = full_state(name, filler)
        applied.touch()
        deadline = time.monotonic() + CONTROL_WAIT
        while not finished.exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        evidence["held_for_control"] = finished.exists()
        evidence["full_after_control"] = full_state(name, filler)
    finally:
        filler.unlink(missing_ok=True)
        checked("sudo", "-n", "zfs", "set", f"quota={before}", name)
    evidence["refused_by_quota"] = done.returncode != 0 and (
        b"Disk quota exceeded" in done.stderr or b"No space left on device" in done.stderr)
    witness.write_text(json.dumps(evidence))
    sys.stdout.buffer.write(done.stdout)
    sys.stderr.buffer.write(done.stderr)
    return done.returncode


def measured_read(real, witness, args, sql):
    """The read as it is, with its result size, the temporary bytes it made and the room the clone had."""
    name, _, _ = clone_of(args)
    available = int(checked("sudo", "-n", "zfs", "list", "-Hp", "-o", "available", name).split()[0])
    count = (b"COPY (SELECT coalesce((SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()), 0) "
             b"+ coalesce((SELECT spill_bytes FROM pg_stat_replication_slots WHERE slot_name = 'tyn_ev'), 0)) TO STDOUT;\n")

    def temporary():
        time.sleep(1)  # statistics of an ended session arrive shortly after it
        return int(subprocess.run([real, *args], input=count, capture_output=True, check=True, timeout=30).stdout)

    # Taken first, so a product that gives up during its own read cannot cut the copy short.
    if witness.with_name("copy-wanted").exists():
        partial = witness.with_name("full.copy.partial")
        try:
            with partial.open("wb") as out:
                copied = subprocess.run([real, *args], input=PEEK_COPY, stdout=out, stderr=subprocess.DEVNULL, timeout=80)
            if copied.returncode == 0:
                partial.replace(witness.with_name("full.copy"))
            else:
                partial.unlink()
        except subprocess.TimeoutExpired:
            partial.unlink()  # no copy, so the size entry stays pending; the sizes are still measured
    before = temporary()
    done = subprocess.run([real, *args], input=sql, capture_output=True, timeout=100)
    witness.write_text(json.dumps({"mode": "measure", "result_bytes": len(done.stdout),
                                   "temp_bytes": temporary() - before, "available_bytes": available}))
    sys.stderr.buffer.write(done.stderr)
    sys.stdout.buffer.write(done.stdout)
    return done.returncode


def drop_judged_copy(copy, receipt, source=None):
    """The judged copy is several GB, so the results keep its size and checksum in its place."""
    if copy.is_file():
        with copy.open("rb") as whole:
            receipt["full_copy"] = {"bytes": copy.stat().st_size,
                                    "sha256": hashlib.file_digest(whole, "sha256").hexdigest()}
        copy.unlink()
        if source is not None:
            source.unlink(missing_ok=True)  # the same bytes, under the run's own folder


def quota_result(receipt, witness, rejected, artifact_absent, error_text, control_complete):
    faulted = receipt["faulted"]
    if not witness.get("refused_by_quota"):
        receipt.update(status="pending", reason="the quota did not stop the read")
    elif not rejected or not artifact_absent:
        receipt.update(status="mismatch", reason="a read stopped by its quota supplied a complete capture")
    elif faulted.get("exit_code") != 4 or "evidence read incomplete" not in error_text:
        receipt.update(status="unfinished", reason="capture did not refuse the read at the expected phase")
    elif not witness.get("held_for_control"):
        receipt.update(status="unfinished", reason="the control trial did not finish while the quota was held")
    elif not all(witness.get(when, {}).get("write_error") for when in ("full_before_control", "full_after_control")):
        receipt.update(status="pending", reason="the clone was not shown full before and after the control trial")
    elif not control_complete:
        receipt.update(status="mismatch", reason="another trial did not go on beside the full one")
    else:
        receipt.update(status="match")
        receipt.pop("reason", None)


def fault_result(receipt, witness, mode, rejected, artifact_absent, error_text):
    intended = (witness.get("complete_copy") is True and witness.get("committed_boundary_messages") is True
                and witness.get("fault_applied") is True and witness.get("real_psql_exit") == 0)
    if mode in ("warning", "publication"):
        intended = intended and witness.get("warning") is True and witness.get("requested_warning") is True
    if not intended:
        receipt.update(status="pending", reason="the real decoder did not produce the specified fault with both committed boundaries")
    elif not rejected or not artifact_absent:
        receipt.update(status="mismatch", reason="faulted read supplied a complete capture")
    elif receipt.get("exit_code") != 4 or "evidence read incomplete" not in error_text:
        receipt.update(status="unfinished", reason="capture did not refuse the read at the expected phase")
    else:
        receipt.update(status="match")
        receipt.pop("reason", None)


def faulted_options(options, directory, mode):
    """A pg-bin folder whose psql applies one fault to the evidence read."""
    wrapper = directory / f"psql-{mode}"
    wrapper.mkdir(mode=0o700)
    witness = wrapper / "witness.json"
    original = Path(options.pg_bin).resolve()
    for program in ("postgres", "pg_waldump"):
        (wrapper / program).symlink_to(original / program)
    launcher = wrapper / "psql"
    command = shlex.join(map(str, (sys.executable, "-B", Path(__file__).resolve(), "_psql_fault", original / "psql", witness, mode)))
    launcher.write_text(f"#!/bin/sh\nexec {command} \"$@\"\n")
    launcher.chmod(0o700)
    return SimpleNamespace(**{**vars(options), "pg_bin": str(wrapper)}), witness


def run_wal_bytes(options, directory, receipt):
    """BM-02.c on a private cluster of the pinned PostgreSQL; only the absolute ceiling exists at first use."""
    transcript = directory / "wal-bytes"
    transcript.mkdir(mode=0o700)
    out = transcript / "report.json"
    receipt.update(status="unfinished", transcript_directory=str(transcript))
    env = {**os.environ, "TYN_PG_BIN": options.pg_bin, "TYN_PG_OPTIONS": "-c wal_level=logical"}
    code, _, _ = run_command([sys.executable, "-B", ROOT / "ci/with_postgres.py", sys.executable, "-B",
                              ROOT / "ci/wal_bytes.py", out], env, timeout=400, transcript=transcript)
    if code or not out.is_file():
        receipt["reason"] = "the log byte count did not finish"
        return
    observed = json.loads(out.read_text())
    receipt.update(status=observed["status"], widths=observed["widths"], compared="absolute ceiling only")
    if observed["status"] == "match":
        receipt.pop("reason", None)
    elif observed["status"] == "pending":
        receipt["reason"] = "not every width was measured on its page"


def run_quota_fault(binary, options, directory, verify, seen, receipt, out, seed, rows, size):
    """The million-row read three ways: whole and measured, under a full quota, and a control beside that one.

    Writes the quota judge's input below `out` and fills the million-row size entry from the whole read.
    A field this run did not produce is left out, and the entry then cannot match.
    """
    from accept_s004_drills import QUOTA_JUDGE, SIZES, judge, measured_trial, quota_sql, size_result
    script = directory / "quota.sql"
    script.write_text(QUOTA_SCRIPT)
    full, faulted, control, failure = {"status": "unfinished"}, {"status": "unfinished"}, {"status": "unfinished"}, []
    receipt.update(status="unfinished", full=full, faulted=faulted, control=control)
    whole, copy = measured_trial(binary, options, directory / "full-read", verify, seen, script, full, copy=True)
    size_result(size, full, copy, rows >= 1_000_000)
    fault_options, witness = faulted_options(options, directory, "quota")
    query = quota_sql(directory)
    if query is not None:
        witness.with_name("committed.sql").write_text(query)
    times = {}

    def timed(name, *args):
        times[name] = {"started_unix_ns": time.time_ns()}
        try:
            capture_case(*args)
        finally:
            times[name]["ended_unix_ns"] = time.time_ns()

    def faulted_capture():
        try:
            timed("limited", binary, fault_options, script, verify, False, faulted, seen)
        except BaseException as error:  # carried to the runner's thread
            failure.append(error)

    thread = threading.Thread(target=faulted_capture)
    thread.start()
    control_complete = False
    try:
        while thread.is_alive() and not witness.with_name("applied").exists():
            time.sleep(0.1)
        if thread.is_alive():
            timed("control", binary, options, ROOT / "fixtures/kcases/k01.sql", verify, False, control, seen)
            control_complete = True
    except ValueError:
        pass
    finally:
        witness.with_name("control-done").touch()
        thread.join()
    if failure and not isinstance(failure[0], ValueError):
        raise failure[0]
    if any(trial.get("recovery", {}).get("status") != "confirmed_clean" for trial in (faulted, control) if "recovery" in trial):
        raise Stop("unfinished", "quota trial cleanup incomplete")
    observation = json.loads(witness.read_text()) if witness.is_file() else {}
    receipt["fault_witness"] = observation
    artifact_absent = "attempt" in faulted and not (attempt_path(faulted["attempt"]) / "evidence/capture.json").exists()
    errors = transcript_text(Path(faulted["transcript_directory"]) / "stderr.log") if "transcript_directory" in faulted else ""
    quota_result(receipt, observation, bool(failure), artifact_absent, errors, control_complete)

    inputs = out / "quota"
    inputs.mkdir(mode=0o700, parents=True)
    (inputs / "quota.sql").write_text(QUOTA_SCRIPT)
    missing = []

    def keep(entry, field, source, name, label):
        if source is not None and source.is_file():
            shutil.copyfile(source, inputs / name)
            entry[field] = name
        else:
            missing.append(f"{label}.{field}")

    def trial(label, record):
        entry = {name: record[name] for name in ("attempt", "exit_code") if name in record}
        missing.extend(f"{label}.{name}" for name in ("attempt", "exit_code") if name not in record)
        written = attempt_path(record["attempt"]) / "evidence/capture.json" if "attempt" in record else None
        entry["capture"] = None
        if written is not None and written.is_file():
            shutil.copyfile(written, inputs / f"{label}.json")
            entry["capture"] = f"{label}.json"
        return entry

    document = {"format": "tyn-s004-quota-drill/1", "script": "quota.sql", "seed": seed,
                "full": trial("full", full), "limited": trial("limited", faulted), "control": trial("control", control)}
    log = attempt_path(faulted["attempt"]) / "postgresql.worker.log" if "attempt" in faulted else None
    keep(document["full"], "copy", copy, "full.copy", "full")
    keep(document["limited"], "output", log, "limited-server.log", "limited")
    keep(document["limited"], "committed", witness.with_name("committed.txt"), "limited-committed.txt", "limited")
    for label in ("limited", "control"):
        document[label].update(times.get(label, {}))
        missing.extend(f"{label}.{name}" for name in ("started_unix_ns", "ended_unix_ns") if name not in times.get(label, {}))
    for when in ("full_before_control", "full_after_control"):
        proof = observation.get(when, {})
        if proof.get("write_error"):
            document[when] = {name: proof[name] for name in ("write_error", "available_bytes")}
        else:
            missing.append(when)
    measured = full.get("measurements", {})
    document["measurements"] = {name: measured[name] for name in SIZES if measured.get(name, 0) > 0}
    missing.extend(f"measurements.{name}" for name in SIZES if name not in document["measurements"])
    write(inputs / "quota.json", document)
    receipt["missing_fields"] = missing
    receipt["judge"] = judge(out / "judge-quota", QUOTA_JUDGE, inputs)
    drop_judged_copy(inputs / "full.copy", receipt, copy)
    states = (receipt["status"], receipt["judge"], "pending" if missing else "match")
    receipt["status"] = next((s for s in ("mismatch", "unfinished", "pending") if s in states), "match")
    if receipt["status"] != "match":
        receipt.setdefault("reason", "the quota judge did not answer match on complete input")


def run_read_fault(binary, options, directory, verify, seen, mode, receipt):
    fault_options, witness = faulted_options(options, directory, mode)
    receipt["status"] = "unfinished"
    rejected = False
    try:
        capture_case(binary, fault_options, ROOT / "fixtures/kcases/k01.sql", verify, False, receipt, seen)
    except ValueError:
        rejected = True
    # A retained clone is never expected evidence of a decoder failure.
    if receipt.get("recovery", {}).get("status") != "confirmed_clean":
        raise Stop("unfinished", "faulted capture cleanup incomplete")
    observation = json.loads(witness.read_text()) if witness.is_file() else {}
    receipt["fault_witness"] = observation
    artifact_absent = not (attempt_path(receipt["attempt"]) / "evidence/capture.json").exists()
    errors = transcript_text(Path(receipt["transcript_directory"]) / "stderr.log")
    fault_result(receipt, observation, mode, rejected, artifact_absent, errors)


def run_all_cuts(binary, options, directory, verify, seen, receipt):
    receipt.update(status="unfinished", trials=[])
    first = {}
    receipt["trials"].append(first)
    run_read_fault(binary, options, directory, verify, seen, "cut", first)
    frames = first.get("fault_witness", {}).get("frames")
    if type(frames) is not int or not 2 <= frames <= 32:
        receipt.update(status="pending", reason="the small K01 read did not expose a bounded complete stream")
        return
    first_cut = frames - 1
    for cut in range(frames + 1):
        if cut == first_cut:
            continue
        trial = {}
        receipt["trials"].append(trial)
        run_read_fault(binary, options, directory, verify, seen, f"cut-{cut}", trial)
        if trial.get("status") == "mismatch":
            receipt["status"] = "mismatch"  # kept if a later cut raises
        if trial.get("fault_witness", {}).get("frames") != frames:
            trial.update(status="pending", reason="the real input frame count changed between cuts")
    states = [trial["status"] for trial in receipt["trials"]]
    receipt["status"] = next((state for state in ("mismatch", "unfinished", "pending") if state in states), "match")
    receipt["cuts"] = frames + 1
    if receipt["status"] == "match":
        receipt.pop("reason", None)


def compare_recovered_trace(frames, c0, oid, expected):
    """Diagnostic only: two committed transactions, one OPEN and one application update."""
    if [frame["kind"] for frame in frames] != ["begin", "message", "commit", "begin", "relation", "update", "commit"]:
        raise ValueError("recovered log does not have the expected diagnostic transaction shape")
    begin, marker, commit, app_begin, relation, update, app_commit = frames
    if (marker["prefix"] != "tyn" or marker["transactional"] is not True
            or not position(c0) <= position(begin["final_lsn"]) == position(commit["commit_lsn"]) < position(commit["end_lsn"])
            or not position(commit["end_lsn"]) <= position(app_begin["final_lsn"]) == position(app_commit["commit_lsn"]) < position(app_commit["end_lsn"])
            or relation["oid"] != oid or relation["schema"] != "public" or relation["name"] != "orders"
            or relation["identity"] != "Full" or update["relation"] != oid
            or [(c["name"], c["type_oid"]) for c in relation["columns"]] != [("id", 20), ("status", 23), ("pad", 25)]):
        raise ValueError("diagnostic log transaction or relation identity incomplete")
    return [["update", update["old"]["row"], update["new"]]] == expected[0]


def recovered_diagnosis(binary, directory, port, options, oid, initial, unaffected, manifest, trace):
    receipt = {"status": "pending", "reason": "diagnostic restart capture incomplete"}
    diagnostic = directory / "recovery-diagnostic"
    diagnostic.mkdir(mode=0o700)
    receipt["artifact_directory"] = str(diagnostic)
    psql = [Path(options.pg_bin) / "psql", "-XqAtw", "-h", directory / "socket", "-p", str(port),
            "-d", options.database, "-v", "ON_ERROR_STOP=1"]

    def query(role, sql):
        answer = subprocess.run([*psql, "-U", role, "-f", "-"], input=sql.encode(), capture_output=True,
                                env={"LC_ALL": "C", "PGCONNECT_TIMEOUT": "5"}, timeout=100)
        if answer.returncode or answer.stderr:
            raise ValueError("diagnostic PostgreSQL read incomplete")
        return answer.stdout

    try:
        inherited = query("tyn_control", "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='tyn_ev';").decode().strip()
        if position(inherited) != position(manifest["start_position"]):
            raise ValueError("recovered slot no longer starts at C0")
        raw = query("tyn_control", """
SET DateStyle = 'ISO';
SET IntervalStyle = 'postgres';
SET extra_float_digits = 1;
SET bytea_output = hex;
SET TimeZone = 'UTC';
COPY (SELECT data FROM pg_logical_slot_peek_binary_changes(
    'tyn_ev', pg_current_wal_lsn(), NULL::integer, 'proto_version', '1',
    'publication_names', 'tyn_all', 'messages', 'true', 'binary', 'false'
)) TO STDOUT (FORMAT binary);
""")
        if len(raw) > 64 * 1024 * 1024:
            raise ValueError("diagnostic COPY exceeds bounded evidence")
        markers = [marker_payload(message) for _, _, message in copy_rows(raw) if message[:1] == b"M"]
        if (len(markers) != 1 or markers[0] is None or markers[0][1] != b"OPEN"
                or markers[0][2].decode() != directory.name.removeprefix("tyn-cell-")):
            raise ValueError("diagnostic log lacks the original OPEN or contains SEAL")
        (diagnostic / "recovery.copy").write_bytes(raw)
        code, _, _ = run_command([binary, "cell", "drill", "decode-recovery", diagnostic], timeout=60)
        if code:
            raise ValueError("diagnostic raw decode failed")
        frames = json.loads((diagnostic / "diagnostic-frames.json").read_text())
        expected, final, _ = full_trace(trace, initial)
        log_ok = compare_recovered_trace(frames, inherited, oid, expected)
        rows, remainder = verified_rows(query("tyn_agent", "BEGIN READ ONLY;\n" + verify_sql(False) + "\nCOMMIT;").decode())
        table_ok = rows == [final[key] for key in sorted(final, key=int)] and remainder == unaffected
        receipt.update(log="match" if log_ok else "mismatch", table="match" if table_ok else "mismatch",
                       status="match" if log_ok and table_ok else "mismatch", raw_sha256=sha(diagnostic / "recovery.copy"),
                       decoded_sha256=sha(diagnostic / "diagnostic-frames.json"))
        receipt.pop("reason", None)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        pass
    return receipt


def run_capture_crash(binary, options, directory, oid, initial, unaffected, manifest, trace, receipt):
    from accept_s003_drills import run_drill
    script = directory / "sync-capture-crash.sql"
    script.write_text("BEGIN;\nSET LOCAL synchronous_commit=on;\nUPDATE public.orders SET status=1 WHERE id=7;\nCOMMIT;\n")
    receipt.update(status="unfinished", fault="capture-crash")

    def diagnose(attempt_directory, port):
        receipt["diagnostic"] = recovered_diagnosis(binary, attempt_directory, port, options, oid, initial, unaffected, manifest, trace)

    run_drill(binary, options.seed, options.database, options.pg_bin, script, "capture-crash", receipt, diagnose)
    if receipt["status"] == "match":
        diagnosis = receipt.get("diagnostic", {})
        receipt["status"] = diagnosis.get("status", "pending")
        if receipt["status"] == "match" and receipt.get("original_capture_incomplete") is True:
            receipt.pop("reason", None)
        elif receipt["status"] == "match":
            receipt.update(status="unfinished", reason="original capture refusal unverified")
        else:
            receipt["reason"] = diagnosis.get("reason", "restart diagnostic does not agree with the surviving data")


def check_reducer_undo(receipt, capture, verification, wal, oid, initial, unaffected, manifest, trace):
    if (capture["seed_id"] != manifest["seed_id"] or capture["manifest_digest"] != manifest["manifest_digest"]
            or position(capture["c0"]) != position(manifest["start_position"])):
        raise ValueError("undo capture belongs to another seed")
    transactions = observed_trace(capture, oid)
    expected, final, _ = full_trace(trace, initial)
    capture_only = capture.get("reducer_status") == "not_run" and all(name not in capture for name in (
        "keys", "differences", "touched", "unchanged_touched"))
    rows, other = verified_rows(verification)
    if (not capture_only or [tx["events"] for tx in transactions if tx["events"]] != expected
            or rows != [final[key] for key in sorted(final, key=int)] or other != unaffected):
        receipt.update(status="mismatch", reason="capture-only undo did not preserve the expected frames and final table")
        return
    receipt.update(status="pending", decoded_frames_preserved=True, reason="capture-only WAL counts unavailable")
    if wal is not None:
        try:
            locator, = [entry["locator"] for entry in capture["wal_relations"] if int(entry["oid"]) == oid]
            equal, counts = wal_counts(wal, locator, transactions, capture["c0"])
            receipt.update(status="match" if equal else "mismatch", wal_counts=counts)
            receipt.pop("reason", None)
        except (ValueError, KeyError, TypeError, IndexError):
            pass


def run_reducer_undo(binary, options, verify, seen, oid, initial, unaffected, manifest, traces, receipt):
    receipt.update(status="unfinished", trials=[])
    for label in ("K01", "K02"):
        trial = {"case": label, "status": "unfinished"}
        receipt["trials"].append(trial)
        capture, verification, wal = capture_case(binary, options, ROOT / "fixtures/kcases" / f"{label.lower()}.sql",
                                                  verify, False, trial, seen, diagnostic="capture-only")
        check_reducer_undo(trial, capture, verification, wal, oid, initial, unaffected, manifest, traces[label])
    states = [trial["status"] for trial in receipt["trials"]]
    receipt["status"] = next((state for state in ("mismatch", "unfinished", "pending") if state in states), "match")
    if receipt["status"] == "match":
        receipt.pop("reason", None)


def component_sample(output, label, cpu):
    sample = json.loads(output)
    changes = 1_000_000 if label == "repeat" else int(label)
    touched, differences = (1, 0) if label == "repeat" else (changes, changes)
    if (sample["workload"] != label or sample["cpu"] != cpu or sample["facts_verified"] is not True
            or sample["changes"] != changes or sample["touched"] != touched
            or sample["differences"] != differences or sample["unchanged_touched"] != touched - differences
            or any(type(sample[name]) is not int or sample[name] < 0 for name in (
                "elapsed_ns", "input_rss_bytes", "peak_rss_bytes", "incremental_peak_bytes"))
            or sample["elapsed_ns"] == 0 or sample["input_rss_bytes"] == 0
            or sample["peak_rss_bytes"] < sample["input_rss_bytes"]
            or sample["incremental_peak_bytes"] != sample["peak_rss_bytes"] - sample["input_rss_bytes"]):
        raise ValueError("component sample does not prove the workload and measured counters")
    sample["changes_per_second"] = changes * 1_000_000_000 / sample["elapsed_ns"]
    return sample


def observed_interval(values, limit, higher):
    if len(values) != REPLAYS or any(not math.isfinite(value) or value < 0 for value in values):
        raise ValueError("ten complete finite component samples required")
    mean = statistics.mean(values)
    radius = 2.262157 * statistics.stdev(values) / math.sqrt(REPLAYS)
    lower, upper = mean - radius, mean + radius
    if higher:
        outcome = "within" if lower >= limit else "outside" if upper < limit else "crosses"
    else:
        outcome = "within" if upper <= limit else "outside" if lower > limit else "crosses"
    return {"mean": mean, "lower": lower, "upper": upper, "limit": limit, "observed_outcome": outcome,
            "method": "unpaired two-sided 95% Student t interval on ten component samples"}


def run_components(directory, target, version, checks, bench, head, host, run_id):
    bench.mkdir(parents=True, mode=0o700)
    raw = {"sha": head, "host": host, "run_id": run_id, "status": "unfinished", "samples": []}
    entry = checks["component_replay"]
    entry.update(status="unfinished", receipt=str(bench / "component.json"))
    try:
        build_dir = directory / "component-build"
        build_dir.mkdir(mode=0o700)
        code, _, _ = run_command([*cargo_tool(version), "build", "--release", "--locked", "--offline", "-p", "tyn-core",
                                   "--example", "reducer_component", "--target-dir", target], cargo_env(), timeout=600,
                                   transcript=build_dir)
        binary = target / "release/examples/reducer_component"
        if code:
            raise ValueError("component release build did not finish")
        raw["binary_sha256"] = sha(binary)
        raw["input_definition_sha256"] = sha(ROOT / "crates/tyn-core/examples/reducer_component.rs")
        cpu = min(os.sched_getaffinity(0))
        raw["cpu"] = cpu
        for label in WORKLOADS:
            for number in range(1, REPLAYS + 1):
                transcript = directory / f"component-{label}-{number}"
                transcript.mkdir(mode=0o700)
                sample = {"workload": label, "run": number, "status": "unfinished", "transcript_directory": str(transcript)}
                raw["samples"].append(sample)
                code, output, errors = run_command(["taskset", "-c", str(cpu), binary, label], timeout=180, transcript=transcript)
                if code:
                    if "component facts did not match" in errors:
                        sample["status"] = raw["status"] = entry["status"] = "mismatch"
                    raise ValueError("component execution incomplete")
                sample.update(component_sample(output, label, cpu), status="match")
                write(bench / "component.json", raw)
        million = [sample for sample in raw["samples"] if sample["workload"] == "1000000"]
        raw["observed_throughput_range"] = [min(s["changes_per_second"] for s in million),
                                             max(s["changes_per_second"] for s in million)]
        raw["observed_peak_delta_bytes"] = max(s["incremental_peak_bytes"] for s in million)
        raw["absolute_intervals"] = {
            "BM-07.a": observed_interval([s["changes_per_second"] for s in million], 200000, True),
            "BM-07.b": observed_interval([s["incremental_peak_bytes"] for s in million], 384 * 1024**2, False),
        }
        raw["status"] = "match"
        entry.update(status="match", samples=len(raw["samples"]))
        entry.pop("reason", None)
        for budget in ("BM-07.a", "BM-07.b"):
            checks[budget]["reason"] = "ten one-core samples and an absolute observation interval are recorded; the approved previous-build paired comparison remains unavailable"
            checks[budget]["absolute_observation"] = raw["absolute_intervals"][budget]
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        entry["reason"] = f"component replay incomplete ({type(error).__name__})"
    finally:
        write(bench / "component.json", raw)
        seal(bench)
        entry["receipt_sha256"] = sha(bench / "component.json")


def sealed_artifact(root, relative, sums):
    path = root / relative
    # A copied run may have a different parent on the collecting host, but its artifacts
    # must be regular files inside this run directory, never links to another attempt.
    if not path.is_file() or path.is_symlink() or path.resolve() != root.resolve() / relative:
        raise ValueError(f"missing or foreign sealed artifact: {relative}")
    checksum = sha(path)
    entries = [line for line in sums if line.partition("  ")[2] == relative]
    if entries != [f"{checksum}  {relative}"]:
        raise ValueError(f"unsealed prior artifact: {relative}")
    return checksum


def prior_stock_receipt(path, head, host):
    """Use the sealed transcript of the same S003 attempt, not just its summary."""
    root = path.parent
    sums = (root / "SHA256SUMS").read_text().splitlines()
    if path.name != "cases.json":
        raise ValueError("expected the S003 cases receipt")
    checksum = sealed_artifact(root, path.name, sums)
    record = json.loads(path.read_text())
    oracle = record.get("stock_oracle", {})
    build = record.get("build", {})
    versions = record.get("versions", {})
    run_id = record.get("run_id", "")
    if (record.get("sha") != head or record.get("host") != host or not re.fullmatch(r"[0-9a-f]{32}", run_id)
            or root.name != run_id or build.get("sha") != head or build.get("profile") != "release"
            or not re.fullmatch(r"[0-9a-f]{64}", build.get("binary_sha256", ""))
            or versions.get("versions_sha256") != sha(ROOT / "versions.toml")
            or oracle.get("status") != "match" or oracle.get("correct") != 20 or oracle.get("false_passes") != 0
            or oracle.get("cases") != {f"K{n:02}": "match" for n in range(1, 21)}
            or not oracle_cleanup_complete(oracle)):
        raise ValueError("prior oracle receipt is incomplete or belongs to another revision/host class")
    transcript = Path(oracle.get("transcript_directory", ""))
    if (not transcript.is_absolute()
            or transcript.parts[-6:] != ("tests", "results", "S003", run_id, "raw", "stock-oracle")):
        raise ValueError("stock transcript was not recorded for this S003 run")
    files = ("raw/stock-oracle/stdout.log", "raw/stock-oracle/stderr.log")
    checksums = {relative: sealed_artifact(root, relative, sums) for relative in files}
    observed = json.loads((root / files[0]).read_text())
    # The measured runner adds these three summary fields after parsing stdout.
    submitted = {key: value for key, value in oracle.items()
                 if key not in ("transcript_directory", "correct", "false_passes")}
    if observed != submitted or observed.get("tool") != "tyn-oracle/1" or observed.get("case") != "all":
        raise ValueError("stock transcript does not supply the recorded oracle result")
    stderr = (root / files[1]).read_text()
    databases = [receipt["database"] for n in range(1, 21) for receipt in oracle["teardown"][f"K{n:02}"]]
    if (len(set(databases)) != len(databases)
            or any(not re.fullmatch(r"tyn_oracle_[0-9a-f]{12}", database) for database in databases)
            or re.findall(r"^check.py: scratch database (tyn_oracle_[0-9a-f]{12})$", stderr, re.M) != databases
            or re.findall(r"^check.py: (k\d{2}) match$", stderr, re.M) != [f"k{n:02}" for n in range(1, 21)]):
        raise ValueError("stock transcript does not identify the recorded scratch attempts and verdicts")
    return {"status": "match", "run_id": run_id, "receipt_sha256": checksum,
            "transcript_sha256": checksums, "cases": 20, "false_passes": 0}


if __name__ == "__main__":
    if len(sys.argv) >= 5 and sys.argv[1] == "_psql_fault":
        sys.exit(psql_fault(*sys.argv[2:5], sys.argv[5:]))
    sys.exit(2)
