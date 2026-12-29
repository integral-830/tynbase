#!/usr/bin/env python3
"""Record S006 producer evidence without grading any case.

trial records the native provision before the independent drive creates its case directory.
The independent attempt ID binds when its real execution is available. report packages a method's own outcome and, where supplied,
projects the touched keys and G10 after-images from its captured report.
A result file for rowbranch or capture off must identify attempt, method, scenario, capture_attempt,
verdict, reason and note. When used with --capture it must also include
capture_sha256. For due K cases, grade applies only the declared script, allowed keys and goal to verified committed facts.
Trust boundary: report never takes a capture method's verdict from a result file. grade gives the
verdict; where no product rule exists (N17, G09, G10, P-*) there is none, except
UNKNOWN for trigger_gap read from a bound incomplete ledger capture. Rival (r4, r6, rowbranch) and capture-off
reports still come from their result files.
A capture is read only with the report-binding.json its publisher wrote beside it for this attempt. Unverified capture gives UNKNOWN; non-K cases remain pending unless a genuine method outcome is supplied.

gate and undo copy named authoritative result files from sealed run
directories. The source must identify the gate, revision, run, host facts
and final status. The output prints the authoritative artifact's digest
for the independently designated references file.
"""

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from accept_s006 import DIGEST, MODES, REPORT_BINDING, artifacts, sha

PROVISION = "tyn-s006-provision/1"
ROOT = Path(__file__).resolve().parents[1]
K_CASES = {f"K{number:02}" for number in (*range(1, 15), 19)}
CASES = {
    *K_CASES,
    "N17", "N21-cascade", "N21-double_set_null", "N22", "N23",
    "G09-large_key", "G09-role_parity", "G10",
    "P-replica", "P-uncovered", "P-ledger", "P-function", "kill-K01",
    # Witness runs need their own provision markers. They get no product K-case verdict.
    "K05-witness", "K11-witness",
}
GATES = {"G04", "BM-01.c", "BM-02.a", "BM-04.a"}
UNDO = {"rollback", "fixture", "C0", "BM-01.c", "BM-02.a", "BM-04.a", "key-seed"}
OIDS = {20, 21, 23, 26}
STATUS_TYPES = {20: "int8", 21: "int2", 23: "int4"}


class Pending(Exception):
    pass


def data(path):
    if path.is_symlink() or not path.is_file():
        raise Pending(f"{path.name} is missing or is not a regular file")
    return json.loads(path.read_bytes())


def directory(root, *segments):
    for segment in segments:
        root = root / segment
        if root.is_symlink():
            raise ValueError("evidence directory is a symbolic link")
        root.mkdir(mode=0o700, exist_ok=True)
    return root


def publish(path, value, extend=False):
    if path.is_symlink():
        raise ValueError("evidence output is a symbolic link")
    if path.exists() and not extend:
        if data(path) != value:
            raise ValueError(f"{path.name} already records different evidence")
        return
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            json.dump(value, output, indent=1, allow_nan=False)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            if extend:
                os.replace(temporary, path)
            else:
                os.link(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
    sync_directory(path.parent)


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def locked(path):
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def validate_case(method, scenario):
    if method == "undo" and scenario in {"K01", "K02"}:
        return
    if method == "rowbranch" and scenario in {"K10", "K11", "K11-witness", "G09-large_key", "G09-role_parity"}:
        return
    if method not in MODES or scenario not in CASES:
        raise ValueError("unknown S006 method or scenario")


def attempt_id(attempt):
    if not isinstance(attempt, str) or not re.fullmatch(r"[0-9a-f]{32}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", attempt):
        raise ValueError("invalid independent case attempt ID")


def provision_record(root, method, scenario):
    return root / "provisions" / method / f"{scenario}.json"


def provision_trial(root, method, scenario, attempt, provision_path):
    validate_case(method, scenario)
    if attempt is not None:
        attempt_id(attempt)
    provision = data(provision_path)
    observed = provision["identity"]
    native = provision["attempt"]
    clone = provision["dataset"]
    system = observed["system_identifier"]
    if (provision["format"] != PROVISION or provision["event"] != "ready"
            or not re.fullmatch(r"[0-9a-f]{32}", native)
            or not re.fullmatch(rf"[A-Za-z0-9_.-]+/workers/{native}", clone)
            or not re.fullmatch(r"[1-9][0-9]*", str(system)) or not 0 < int(system) < 2**64
            or not re.fullmatch(r"[A-Za-z0-9_]+", observed["database"])
            or Path(observed["data_directory"]).parts[-2:] != (native, "data")
            or not Path(observed["data_directory"]).is_absolute()
            or type(observed["server_start_us"]) is not int or observed["server_start_us"] <= 0
            or not DIGEST.fullmatch(provision["seed_manifest_digest"]) or provision["mode"] not in MODES):
        raise ValueError("the provisioner did not record a live owned database")
    if method not in ("undo", "rowbranch") and method != provision["mode"]:
        raise ValueError("the provisioned capture mode does not match the case")
    binding = {"attempt": attempt, "capture_attempt": native, "method": method, "scenario": scenario,
               "provision": provision, "provision_sha256": sha(provision_path)}
    parent = directory(root, "provisions", method)
    marker = parent / f"{scenario}.json"
    index = root / "trials.json"
    key = f"{method}/{scenario}"
    named = {field: observed[field] for field in ("system_identifier", "database")}
    with locked(root / ".trials.lock"):
        trials = data(index) if index.exists() else {}
        if key in trials and (trials[key] != named or not marker.exists()):
            raise ValueError("the trials index already has unrelated evidence for this case")
        for other in trials:
            if other == key:
                continue
            folder, label = other.split("/", 1)
            validate_case(folder, label)
            bound_path = provision_record(root, folder, label)
            if bound_path.resolve() != bound_path:
                raise ValueError("a recorded provision points outside the receipt root")
            bound = data(bound_path)
            if (attempt is not None and attempt == bound["attempt"]) or native == bound["capture_attempt"]:
                raise ValueError("one attempt cannot represent more than one S006 case")
        if marker.exists():
            previous = data(marker)
            if any(previous[name] != binding[name] for name in binding if name != "attempt"):
                raise ValueError("the case already identifies another native trial")
            if attempt is not None and previous["attempt"] not in (None, attempt):
                raise ValueError("the case already identifies another execution")
            if attempt is None:
                binding["attempt"] = previous["attempt"]
        retain(provision_path, parent / f"{scenario}.marker.json")
        publish(marker, binding, extend=marker.exists() and data(marker) != binding)
        if key not in trials:
            publish(index, {**trials, key: named}, extend=True)
    return marker


def bind_execution(root, method, scenario, attempt):
    attempt_id(attempt)
    marker = provision_record(root, method, scenario)
    binding = data(marker)
    if binding["attempt"] not in (None, attempt):
        raise ValueError("execution identifies another case attempt")
    return data(provision_trial(root, method, scenario, attempt, marker.with_name(f"{scenario}.marker.json")))


def integer_value(value):
    if type(value) is int or isinstance(value, str) and re.fullmatch(r"-?(?:0|[1-9][0-9]*)", value):
        return int(value)
    raise ValueError("captured integer value is missing or malformed")


def key_value(encoded):
    raw = bytes.fromhex(encoded)
    values = []
    while raw:
        if len(raw) < 8:
            raise ValueError("incomplete captured key")
        oid = int.from_bytes(raw[:4], "big")
        length = int.from_bytes(raw[4:8], "big")
        if oid == 0 or length > len(raw) - 8:
            raise ValueError("invalid captured key")
        value = raw[8:8 + length].decode()
        if oid in OIDS:
            integer_value(value)
        values.append(value)
        raw = raw[8 + length:]
    if not values:
        raise ValueError("empty captured key")
    return values[0] if len(values) == 1 else values


def captured_facts(record):
    fmt = record["format"]
    if fmt == "tyn-capture/1":
        metadata = {frame["oid"]: frame for frame in record["frames"] if frame["kind"] == "relation"}
        encoded = "key"
    elif fmt == "tyn-rival-facts/1" and record["capture_status"] == "complete":
        metadata = {relation["oid"]: relation for relation in record["relations"]}
        encoded = "encoded"
    else:
        raise Pending("complete method capture is missing")
    touched = record["touched"]
    if any(row["relation"] not in metadata for row in touched):
        raise ValueError("a captured key has no relation metadata")
    if len({row["relation"] for row in touched}) > 1:
        raise Pending("touched keys from multiple tables need a method report")
    return [key_value(row[encoded]) for row in touched]


def relation_metadata(record):
    listed = (record["relations"] if record["format"] == "tyn-rival-facts/1" else
              [frame for frame in record["frames"] if frame.get("kind") == "relation"])
    return {entry["oid"]: entry for entry in listed}


def touched_by_table(record):
    """Touched keys as {"schema.table": [keys]}, for a case whose changes span tables."""
    relations = relation_metadata(record)
    encoded = "key" if record["format"] == "tyn-capture/1" else "encoded"
    tables = {}
    for row in record["touched"]:
        entry = relations[row["relation"]]
        tables.setdefault(f"{entry['schema']}.{entry['name']}", []).append(key_value(row[encoded]))
    return tables


def g10_events(record):
    if record["format"] != "tyn-capture/1":
        raise Pending("G10 needs actual log after-images")
    relation = None
    columns = None
    pending = None
    observed = []
    for frame in record["frames"]:
        kind = frame["kind"]
        if kind == "begin":
            if pending is not None:
                raise ValueError("nested capture transaction")
            pending = []
        elif kind == "commit":
            if pending is None:
                raise ValueError("capture commit has no begin")
            observed.extend(pending)
            pending = None
        elif kind == "relation" and (frame["schema"], frame["name"]) == ("public", "g10_orders"):
            layout = [column["name"] for column in frame["columns"]]
            if relation is not None and (relation, columns) != (frame["oid"], layout):
                raise ValueError("G10 relation changed during capture")
            relation, columns = frame["oid"], layout
        elif relation is not None and kind in ("insert", "update") and frame["relation"] == relation:
            if pending is None or len(frame["new"]) != len(columns):
                raise ValueError("incomplete G10 after-image")
            pending.append([str(integer_value(frame["new"][columns.index("id")])),
                            integer_value(frame["new"][columns.index("value")])])
    if pending is not None:
        raise ValueError("uncommitted capture transaction")
    if relation is None:
        raise Pending("G10 relation evidence is missing")
    return observed


def sealed_bytes(path):
    if path.is_symlink() or not path.is_file():
        raise Pending(f"{path.name} has no authoritative run output")
    checksums = path.with_name("SHA256SUMS")
    if checksums.is_symlink() or not checksums.is_file():
        raise Pending("the source run has no checksum manifest")
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    entries = [entry.partition("  ")[0] for entry in checksums.read_text().splitlines()
               if entry.partition("  ")[2] == path.name]
    if entries != [digest]:
        raise ValueError("the authoritative result does not match its run checksum")
    return raw, digest


def sealed_json(path):
    raw, digest = sealed_bytes(path)
    return json.loads(raw), raw, digest


def bound_capture(binding, capture_path):
    if capture_path.is_symlink() or not capture_path.is_file():
        raise Pending("the recorded capture is missing")
    capture = data(capture_path)
    provision = binding["provision"]
    mode = provision["mode"]
    if capture.get("format") == "tyn-capture/1":
        if (mode != "log" or capture.get("attempt") != binding["capture_attempt"]
                or capture.get("manifest_digest") != provision["seed_manifest_digest"]):
            raise ValueError("the captured report belongs to a different log trial")
    elif capture.get("format") == "tyn-rival-facts/1":
        if capture.get("mode") != mode or mode not in MODES[2:]:
            raise ValueError("the captured report belongs to a different ledger mode")
        # A ledger report has no attempt field. Its native measurement marker must accompany its bytes.
        markers = [path for name in ("measurement.json", "cell.json")
                   if (path := capture_path.with_name(name)).is_file()]
        if not markers or any(data(path) != provision for path in markers):
            raise Pending("the ledger capture has no matching native provision marker")
    else:
        raise Pending("the method has no recognized captured facts")
    # The publisher wrote this beside the report, so a stale report cannot borrow a current marker.
    published = {"format": REPORT_BINDING, "attempt": binding["capture_attempt"], "mode": mode,
                 "report_sha256": sha(capture_path)}
    if data(capture_path.with_name("report-binding.json")) != published:
        raise ValueError("the captured report was not published by this measured attempt")
    return capture


def position(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def log_boundaries(capture):
    frames = capture["frames"]
    try:
        before = frames[:3]
        after = frames[-3:]
        if len(frames) < 6:
            return False
        lower = position(capture["c0"])
        for boundary in (before, after):
            begin, marker, commit = boundary
            if ([frame["kind"] for frame in boundary] != ["begin", "message", "commit"]
                    or marker["prefix"] != "tyn" or marker["transactional"] is not True
                    or begin["final_lsn"] != commit["commit_lsn"]
                    or not lower <= position(marker["lsn"]) <= position(commit["commit_lsn"]) < position(commit["end_lsn"])):
                return False
            lower = position(commit["end_lsn"])
        return lower == position(capture["seal_end"]) and not any(
            frame.get("kind") == "message" and frame.get("prefix") == "tyn" for frame in frames[3:-3])
    except (KeyError, ValueError, TypeError):
        return False


def complete_capture(capture):
    if capture.get("format") == "tyn-capture/1":
        # A client timeout does not undo what already committed; the sealed facts still count.
        if (capture.get("script_status") not in ("completed", "client_timeout") or capture.get("agent_sessions_gone_at_seal") is not True
                or capture.get("prepared_empty_at_seal") is not True or not capture.get("c0")
                or not capture.get("seal_end") or not isinstance(capture.get("frames"), list)
                or not log_boundaries(capture)):
            return False
    elif capture.get("capture_status") != "complete" or not capture.get("relations"):
        return False
    return all(isinstance(capture.get(name), list) for name in ("keys", "touched", "differences"))


def case_policy(scenario):
    # Read only the declared input script, allowed keys and goal, never the expected outcome fields.
    if scenario not in K_CASES and scenario != "kill-K01":
        raise Pending("the minimal K-case policy does not cover this scenario")
    case = "K01" if scenario == "kill-K01" else scenario
    fixture = ROOT / "fixtures/kcases"
    record = data(fixture / f"{case.lower()}.json")
    runs, goal = record["runs"], record["goal"]
    if len(runs) != 1:
        raise Pending("a single case policy is required")
    name, allowed = (runs[0][field] for field in ("script", "allowed"))
    script = fixture / name
    if script.resolve() != script or script.parent != fixture or not isinstance(allowed, list) or any(
            not isinstance(key, str) for key in allowed) or not isinstance(goal, dict) or not goal or any(
            not isinstance(pair, list) or len(pair) != 2 for pair in goal.values()):
        raise ValueError("invalid case script, allowed keys or goal")
    return sha(script), set(allowed), goal


def final_changes(relations, facts, encoded):
    """Committed status changes as {key: [before, after]}, encoded like a case goal."""
    changes = {}
    for row, fact in facts:
        first, last = fact["first"], fact["last"]
        if first == last:
            continue
        columns = relations[row["relation"]]["columns"]
        names = [column["name"] for column in columns]
        status, pad = names.index("status"), names.index("pad")
        pair = []
        for image in (first, last):
            if image is None:
                pair.append("absent")
                continue
            if len(image) != len(names) or isinstance(image[pad], dict):
                raise ValueError("incomplete captured row image")
            value = image[status]
            if value is not None:
                integer_value(value)
            pair.append("null" if value is None else f"{STATUS_TYPES[columns[status]['type_oid']]}:{value}")
        if first is not None and last is not None and first[pad] != last[pad]:
            pair[1] += "+pad"
        changes[key_value(row[encoded])] = pair
    return changes


NCASES = {"N21-cascade", "N21-double_set_null", "N22", "N23"}


def consistent_facts(capture):
    """The key encoding name and (row, fact) pairs, or None when the capture contradicts itself."""
    log = capture["format"] == "tyn-capture/1"
    encoded = "key" if log else "encoded"
    touched, differences, facts = (capture[name] for name in ("touched", "differences", "keys"))
    pairs = [(fact if log else fact["key"], fact) for fact in facts]
    def row_key(row):
        return row["relation"], row[encoded]
    fact_keys = {row_key(row) for row, _ in pairs}
    changed = {row_key(row) for row, fact in pairs if fact["first"] != fact["last"]}
    touched_keys = {row_key(row) for row in touched}
    if (len(fact_keys) != len(facts) or len(touched_keys) != len(touched)
            or touched_keys != fact_keys or changed != {row_key(row) for row in differences}):
        return None
    return encoded, pairs


def ncase_policy(scenario):
    """The declared script, allowed keys per table and goal of a named case with a public policy."""
    case, _, sub = scenario.partition("-")
    folder = ROOT / "fixtures/ncases" / case
    record = data(folder / "policy.json")
    entry = record["subcases"][sub or "main"]
    if record["format"] != "tyn-ncase-policy/1" or record["case"] != case:
        raise ValueError("invalid case policy")
    if entry["script"] is None:
        raise Pending("no public script shows what ran in this case")
    script = folder / entry["script"]
    if script.resolve() != script or script.parent != folder:
        raise ValueError("invalid case script")
    return sha(script), entry["allowed"], entry["goal"]


def meets(first, last, columns, wanted):
    """Whether one changed row ended as its goal says: absent, or only the named columns moved."""
    if wanted == "absent":
        return first is not None and last is None
    names = [column["name"] for column in columns]
    if first is None or last is None or len(first) != len(names) or len(last) != len(names):
        return False
    def typed(image, index):
        value = image[index]
        return "null" if value is None else f"{STATUS_TYPES[columns[index]['type_oid']]}:{value}"
    moved = {names[i] for i in range(len(names)) if first[i] != last[i]}
    return moved == set(wanted) and all(
        [typed(first, names.index(name)), typed(last, names.index(name))] == pair for name, pair in wanted.items())


def grade_ncase(capture, allowed, goal):
    """(verdict, reason) for a complete capture, else (None, None): such a case stays pending."""
    if not complete_capture(capture) or (checked := consistent_facts(capture)) is None:
        return None, None
    encoded, pairs = checked
    relations = relation_metadata(capture)
    rows = [(f"{relations[row['relation']]['schema']}.{relations[row['relation']]['name']}",
             key_value(row[encoded]), relations[row["relation"]]["columns"], fact) for row, fact in pairs]
    if any(key not in allowed.get(table, ()) for table, key, _, _ in rows):
        return "FAIL", "key_not_allowed"
    changed = {(table, key): (fact["first"], fact["last"], columns)
               for table, key, columns, fact in rows if fact["first"] != fact["last"]}
    wanted = {(table, key): end for table, ends in goal.items() for key, end in ends.items()}
    if changed.keys() != wanted.keys() or not all(
            meets(first, last, columns, wanted[name]) for name, (first, last, columns) in changed.items()):
        return "FAIL", "goal_not_met"
    return "PASS", None


def grade_capture(capture, allowed, goal):
    if not complete_capture(capture):
        return "UNKNOWN", None, None
    form = capture["format"]
    relations = (capture["relations"] if form == "tyn-rival-facts/1" else
                 [frame for frame in capture["frames"] if frame.get("kind") == "relation"])
    orders = {entry["oid"] for entry in relations
              if (entry["schema"], entry["name"]) == ("public", "orders")}
    if len(orders) > 1:
        return "UNKNOWN", None, None
    checked = consistent_facts(capture)
    if checked is None:
        return "UNKNOWN", None, None
    encoded, facts_with_keys = checked
    if any(row["relation"] not in orders for row, _ in facts_with_keys):
        return "UNKNOWN", None, None
    keys = [key_value(row[encoded]) for row in capture["touched"]]
    if any(not isinstance(key, str) for key in keys):
        return "UNKNOWN", None, None
    if set(keys) - allowed:
        return "FAIL", "key_not_allowed", keys
    try:
        changes = final_changes({entry["oid"]: entry for entry in relations}, facts_with_keys, encoded)
    except (KeyError, ValueError, TypeError, IndexError):
        return "UNKNOWN", None, None
    return ("PASS", None, keys) if changes == goal else ("FAIL", "goal_not_met", keys)


def retain(path, destination):
    if path.resolve() == destination:
        return sha(path)
    if path.is_symlink() or not path.is_file():
        raise Pending("source artifact is unavailable")
    digest = sha(path)
    if destination.exists():
        if destination.is_symlink() or sha(destination) != digest:
            raise ValueError("the existing source artifact differs")
        return digest
    with destination.open("xb") as output, path.open("rb") as original:
        shutil.copyfileobj(original, output)
        output.flush()
        os.fsync(output.fileno())
    if sha(destination) != digest:
        raise ValueError("source artifact changed while copying")
    sync_directory(destination.parent)
    return digest


def same_identity(wanted, live):
    return (isinstance(live, dict) and wanted.keys() == live.keys()
            and all(str(wanted[key]) == str(live[key]) for key in wanted))


def grade_case(root, method, scenario, capture_path, execution_path):
    validate_case(method, scenario)
    if method not in (*MODES[1:], "undo"):
        raise Pending("this method has no product K-case verdict")
    case = root / method / scenario
    if case.resolve() != case:
        raise ValueError("case directory is outside the receipt root")
    execution = data(execution_path)
    marker = provision_record(root, method, scenario)
    provision = data(marker)
    if (execution.get("method"), execution.get("scenario")) != (method, scenario):
        raise Pending("the observed execution identifies another case")
    binding = bind_execution(root, method, scenario, execution["attempt"])
    report = {name: binding[name] for name in ("attempt", "method", "scenario")}
    # The judge counts UNKNOWN as a match for some cases, so only a K case starts with it.
    ungraded = "UNKNOWN" if scenario in K_CASES or scenario == "kill-K01" else None
    report.update(verdict=ungraded, reason=None, note="unverified case or coverage", touched=None)
    source = {"provision_sha256": sha(marker)}
    try:
        # Native identity distinguishes sibling clones with identical PostgreSQL system IDs.
        if (execution.get("format") != "tyn-s006-truth/1"
                or not same_identity(provision["provision"]["identity"], execution.get("live_identity"))):
            raise Pending("the observed script execution belongs to another or unverified trial")
        source["execution_sha256"] = retain(execution_path, case / "raw-execution.json")
        capture = bound_capture(binding, capture_path)
        source["capture_sha256"] = retain(capture_path, case / "raw-capture.json")
        if scenario in K_CASES or scenario == "kill-K01":
            script, allowed, goal = case_policy(scenario)
            if scenario == "kill-K01" and not (
                    execution.get("commit_checkpoint") and execution.get("killed_before_result")
                    and isinstance(execution.get("teardown"), dict)
                    and {name: execution["teardown"].get(name) for name in ("processes_gone", "sessions", "prepared")}
                    == {"processes_gone": True, "sessions": 0, "prepared": 0}
                    and execution.get("recovery_exit") == 0):
                raise Pending("commit-before-result recovery is not verified")
            if execution.get("script_sha256") != script:
                raise Pending("the executed case script is not verified")
            source["script_sha256"] = script
            verdict, reason, touched = grade_capture(capture, allowed, goal)
            report.update(verdict=verdict, reason=reason, touched=touched,
                          note=None if verdict != "UNKNOWN" else "capture coverage incomplete")
        elif scenario in NCASES and complete_capture(capture):
            script, allowed, goal = ncase_policy(scenario)
            if execution.get("script_sha256") != script:
                raise Pending("the executed case script is not verified")
            source["script_sha256"] = script
            verdict, reason = grade_ncase(capture, allowed, goal)
            report.update(verdict=verdict, reason=reason, note=None if verdict else report["note"])
            # N21 cascades into a second table, so its keys are listed per table.
            report["touched"] = (touched_by_table(capture) if scenario.startswith("N21-")
                                 else captured_facts(capture))
        elif complete_capture(capture):
            report["touched"] = captured_facts(capture)
            if scenario == "G10" and method == "log":
                report["events"] = g10_events(capture)
        elif scenario.startswith("P-") and capture.get("capture_status") == "incomplete":
            report.update(verdict="UNKNOWN", reason=capture.get("reason"), note="capture coverage incomplete")
        elif scenario == "N17" and capture.get("capture_status") == "incomplete":
            # Only an explicit observed coverage reason can be used for an UNKNOWN verdict.
            if capture.get("reason") in ("trigger_gap", "seed capture catalog versions differ"):
                report.update(verdict="UNKNOWN", reason="trigger_gap")
    except (Pending, OSError, ValueError, KeyError, TypeError):
        # Unverified inputs never authorize a PASS or FAIL.
        pass
    publish(case / "report-source.json", source)
    publish(case / "report.json", report)
    return case / "report.json"


def report_case(root, method, scenario, result_path, capture_path=None):
    if method in ("r4", "r6"):
        allowed = {"r4": {"K01", "K02", "K03", "K04", "K05"}, "r6": {"K01", "K02"}}
        result, _, digest = sealed_json(result_path)
        if scenario not in allowed[method]:
            raise ValueError("unknown record-only rival case")
        if result.get("format") == "tyn-local-control/1" and method == "r4":
            if (result.get("rival"), result.get("case"), result.get("status")) != ("R4", scenario, "observed"):
                raise Pending("R4 has no completed prevention observation")
            if type(result["setup_ns"]) is not int or result["setup_ns"] < 0:
                raise ValueError("invalid observed R4 setup time")
            report = {"verdict": result.get("product_verdict"), "setup_seconds": result["setup_ns"] / 1e9,
                      "prevention_verdict": result["prevention_verdict"], "status": "observed"}
        else:
            if ((result.get("method"), result.get("scenario")) != (method, scenario)
                    or result.get("verdict") not in {None, "PASS", "FAIL", "UNKNOWN"}
                    or type(result.get("setup_seconds")) not in (int, float)
                    or not 0 <= result["setup_seconds"] < float("inf")):
                raise Pending("the rival has no completed observed result")
            report = {field: result[field] for field in ("verdict", "setup_seconds")}
        for field in ("sha", "host_facts_sha256"):
            if field in result:
                report[field] = result[field]
        case = directory(root, method, scenario)
        retain(result_path, case / "raw-result.json")
        publish(case / "report-source.json", {"result_sha256": digest})
        publish(case / "report.json", report)
        return case / "report.json"

    validate_case(method, scenario)
    if method in (*MODES[1:], "undo") and scenario in K_CASES | {"kill-K01"}:
        raise Pending("K-case reports require the product grade command")
    if method in MODES[1:]:
        raise Pending("a capture method's verdict comes only from grade on its bound capture, not a result file")
    case = directory(root, method, scenario)
    if case.resolve() != case:
        raise ValueError("case directory is outside the receipt root")
    result, _, digest = sealed_json(result_path)
    binding = bind_execution(root, method, scenario, result["attempt"])
    trial = data(root / "trials.json")[f"{method}/{scenario}"]
    if any(trial[key] != binding["provision"]["identity"][key] for key in ("system_identifier", "database")):
        raise ValueError("provision identity no longer matches the trial")
    if (any(result[name] != binding[name] for name in ("method", "scenario", "attempt", "capture_attempt"))
            or result["verdict"] not in ({"PASS", "FAIL", "UNKNOWN", "unsupported"} if method == "rowbranch" else {"PASS", "FAIL", "UNKNOWN"})
            or any(not isinstance(result[key], (str, type(None))) for key in ("reason", "note"))):
        raise ValueError("the product verdict belongs to another trial or is incomplete")
    report = {name: result[name] for name in ("attempt", "method", "scenario", "verdict", "reason", "note")}
    source = {"result_sha256": retain(result_path, case / "raw-result.json")}
    if source["result_sha256"] != digest:
        raise ValueError("the observed method outcome changed")
    if capture_path is not None:
        if capture_path.is_symlink() or not capture_path.is_file():
            raise Pending("the requested captured report is missing")
        logged = bound_capture(binding, capture_path)
        capture_hash = sha(capture_path)
        if result["capture_sha256"] != capture_hash:
            raise ValueError("the captured report does not belong to the recorded method outcome")
        if not complete_capture(logged) and result["verdict"] != "UNKNOWN":
            raise Pending("an incomplete capture cannot supply a definitive verdict")
        report["touched"] = captured_facts(logged) if complete_capture(logged) else None
        source["capture_sha256"] = retain(capture_path, case / "raw-capture.json")
    else:
        report["touched"] = result.get("touched")
        if report["touched"] is not None and not isinstance(report["touched"], list):
            raise ValueError("the recorded method output has no compatible touched keys")
    publish(case / "report-source.json", source)
    publish(case / "report.json", report)
    return case / "report.json"


def copy_artifacts(source, origin, output, host_facts, original, digest):
    manifest = {"authoritative.json": digest}
    with (output / "authoritative.json").open("xb") as stream:
        stream.write(original)
        stream.flush()
        os.fsync(stream.fileno())
    facts = host_facts.read_bytes()
    retain(host_facts, output / "host-facts.txt")
    manifest["host-facts.txt"] = hashlib.sha256(facts).hexdigest()
    sealed = {}
    for line in (origin / "SHA256SUMS").read_text().splitlines():
        checksum, sep, name = line.partition("  ")
        if not sep or name in sealed:
            raise ValueError("invalid or duplicate source checksum entry")
        sealed[name] = checksum
    artifacts(origin, sealed)
    if any(sealed.get(name) != expected for name, expected in source.get("artifacts", {}).items()):
        raise ValueError("the run artifact manifest differs from its sealed files")
    for name, expected in sealed.items():
        dest = output / "raw" / name
        dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if retain(origin / name, dest) != expected:
            raise ValueError("a raw artifact changed while copying")
        manifest[dest.relative_to(output).as_posix()] = expected
    if len(sealed) == 1 and not any(isinstance(source.get(field), (list, dict)) and source[field]
                                     for field in ("samples", "cases", "attempts", "remaining", "conditions")):
        raise Pending("the authoritative result has no raw run evidence")
    manifest["raw/SHA256SUMS"] = retain(origin / "SHA256SUMS", output / "raw/SHA256SUMS")
    return manifest


def named_gate(result, name):
    names = [result[key] for key in ("gate", "budget", "benchmark", "check") if key in result]
    if names and all(observed == name for observed in names):
        return result
    if name in {"G04", "BM-01.c"} and result.get("step") in {"S004", "S005"}:
        return result.get("conditions", {}).get("G04_log" if name == "G04" else name, {})
    raise ValueError("the authoritative result identifies another gate")


def pack_run(root, area, name, result_path, host_facts, expected_sha, choice=None):
    if area not in ("gates", "undo") or name not in (GATES if area == "gates" else UNDO):
        raise ValueError("unknown S006 gate or undo receipt")
    result, raw, digest = sealed_json(result_path)
    gate = named_gate(result, name)
    run = result.get("run_id")
    if (not re.fullmatch(r"[0-9a-f]{40}", expected_sha) or result["sha"] != expected_sha
            or not isinstance(run, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", run)):
        raise ValueError("the authoritative result identifies another gate, build or run")
    if gate.get("status") not in {"match", "mismatch"}:
        raise Pending("the authoritative run has no completed gate verdict")
    if host_facts.is_symlink() or not host_facts.is_file():
        raise Pending("the measured host facts are missing")
    host_hash = sha(host_facts)
    recorded_host = result.get("host_facts_sha256")
    if recorded_host is None:
        _, recorded_host = sealed_bytes(result_path.with_name("host-facts.txt"))
    if recorded_host != host_hash:
        raise ValueError("the authoritative run belongs to other host facts")
    if area == "undo":
        if (choice not in {"log", "key"}
                or result.get("choice", choice) != choice
                or name not in GATES and result.get("choice") != choice):
            raise ValueError("undo receipt does not identify the selected method")
        if name == "key-seed" and (choice != "key" or result.get("capture_mode") != "key"):
            raise ValueError("the source does not record a key seed")
        if name == "rollback" and (not isinstance(result.get("remaining"), list)
                                   or result["status"] == "match" and result["remaining"]):
            raise ValueError("rollback does not confirm the resources it left")
    parent = directory(root, area)
    target = parent / name
    tmp = Path(tempfile.mkdtemp(prefix=".receipt-", dir=parent))
    try:
        receipt = {"gate": name, "attempt": run, "sha": expected_sha, "host_facts_sha256": host_hash,
                   "status": gate["status"],
                   "artifacts": copy_artifacts(result, result_path.parent.resolve(), tmp, host_facts, raw, digest)}
        if receipt["artifacts"]["host-facts.txt"] != host_hash:
            raise ValueError("host facts changed while copying")
        if area == "undo":
            receipt["choice"] = choice
        if name == "rollback":
            receipt["remaining"] = result["remaining"]
        publish(tmp / "receipt.json", receipt)
        with locked(parent / ".receipts.lock"):
            if target.is_symlink():
                raise ValueError("the requested receipt location is a symbolic link")
            if target.exists():
                if data(target / "receipt.json") != receipt:
                    raise ValueError("this named gate or undo already records another run")
                artifacts(target, receipt["artifacts"])
            else:
                os.rename(tmp, target)
                sync_directory(parent)
    finally:
        if tmp.exists():
            shutil.rmtree(tmp)
    return target / "receipt.json", digest


def main(args):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", required=True, type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("trial", "report", "grade"):
        command = commands.add_parser(name)
        command.add_argument("method")
        command.add_argument("scenario")
        if name == "trial":
            command.add_argument("--attempt")
            command.add_argument("--provision", type=Path, required=True)
        elif name == "report":
            command.add_argument("--result", type=Path, required=True)
            command.add_argument("--capture", type=Path)
        else:
            command.add_argument("--capture", type=Path, required=True)
            command.add_argument("--execution", type=Path, required=True)
    for name in ("gate", "undo"):
        command = commands.add_parser(name)
        command.add_argument("name", choices=sorted(GATES if name == "gate" else UNDO))
        command.add_argument("--result", type=Path, required=True)
        command.add_argument("--host-facts", type=Path, required=True)
        command.add_argument("--sha", required=True)
        if name == "undo":
            command.add_argument("--choice", choices=("log", "key"), required=True)
    options = parser.parse_args(args)
    try:
        if options.root.is_symlink():
            raise ValueError("receipt root must be an ordinary directory")
        options.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        root = options.root.resolve(strict=True)
        if options.command == "trial":
            path = provision_trial(root, options.method, options.scenario, options.attempt, options.provision)
        elif options.command == "report":
            path = report_case(root, options.method, options.scenario, options.result, options.capture)
        elif options.command == "grade":
            path = grade_case(root, options.method, options.scenario, options.capture, options.execution)
        else:
            area = "gates" if options.command == "gate" else "undo"
            path, digest = pack_run(root, area, options.name, options.result, options.host_facts,
                                    options.sha, getattr(options, "choice", None))
            print(json.dumps({"receipt": str(path), "artifact_sha256": digest}))
            return 0
        print(json.dumps({"receipt": str(path)}))
        return 0
    except Pending as error:
        print(f"S006 host evidence pending: {error}", file=sys.stderr)
        return 3
    except (OSError, ValueError, TypeError, KeyError, IndexError) as error:
        print(f"S006 host evidence unavailable ({type(error).__name__})", file=sys.stderr)
        return 4


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
