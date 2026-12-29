"""Judge the S004 quota drill: python3 tools/oracle/judge_s004_quota.py DIR

The plan: the read of one 1,000,000-row transaction with enough space keeps every committed row
record; the same read on a branch whose quota runs out has no complete result, even if it
returned a prefix; a trial running beside it still matches K01. A missing or unreadable input is
"pending", never "match". DIR/quota.json is what ci/accept_s004_checks.py writes.
"""
import hashlib
import json
import pathlib
import re
import sys

ROWS = 1_000_000
# The statement of the drill, so the judge knows the count: exactly ROWS update records.
SCRIPT = ("UPDATE public.orders SET status = 3 WHERE id IN "
          f"(SELECT id FROM public.orders ORDER BY id LIMIT {ROWS});")
NO_SPACE = ("Disk quota exceeded", "No space left on device")
REFUSED = ("EDQUOT", "ENOSPC")
# Server log lines behind an epoch time stamp. Only logical decoding writes this spill message.
SPILL = re.compile(rf"[\d.]+ ERROR:  could not write to data file for XID \d+: (?:{'|'.join(NO_SPACE)})")
DECODING = re.compile(r'[\d.]+ LOG:  starting logical decoding for slot "([^"]*)"')
FULL = ("full_before_control", "full_after_control")
# The script committed: the statement's rows hold its value. Run on the limited clone after the failure.
COMMITTED_SQL = f"SELECT count(*) FROM (SELECT status FROM public.orders ORDER BY id LIMIT {ROWS}) t WHERE status = 3;"
MEASURES = ("temp_bytes", "result_bytes", "available_bytes", "capture_peak_bytes")
EXIT = {"match": 0, "mismatch": 1, "usage": 2, "pending": 4}


def position(text):
    high, low = text.split("/")
    return int(high, 16) * 2**32 + int(low, 16)


def transactions(capture):
    """The committed transactions of a complete stream, or None for a stream that is not one."""
    found, current, end = [], None, None
    for frame in capture["frames"]:
        kind = frame["kind"]
        if kind == "begin":
            if current is not None:
                return None
            current = []
        elif current is None:
            return None
        elif kind == "commit":
            found.append(current)
            current, end = None, position(frame["end_lsn"])
        else:
            current.append(frame)
    marked = lambda frames: any(f["kind"] == "message" and f.get("prefix") == "tyn" for f in frames)
    if current is not None or len(found) < 2 or end != position(capture["seal_end"]) \
            or not (marked(found[0]) and marked(found[-1])):
        return None
    return found


def updates(found):
    return [frame for tx in found for frame in tx if frame["kind"] == "update"]


def read_capture(folder, run):
    return json.loads((folder / run["capture"]).read_bytes()) if run["capture"] else None


def messages(data):
    """The pgoutput messages of a binary COPY with one column, as the server sends it."""
    if not data.startswith(b"PGCOPY\n\xff\r\n\0"):
        raise ValueError("not a binary COPY")
    offset = 19 + int.from_bytes(data[15:19], "big")
    while True:
        columns = int.from_bytes(data[offset:offset + 2], "big", signed=True)
        if columns == -1 and offset + 2 == len(data):
            return
        size = int.from_bytes(data[offset + 2:offset + 6], "big", signed=True)
        if columns != 1 or size <= 0 or offset + 6 + size > len(data):
            raise ValueError("incomplete binary COPY")
        yield data[offset + 6:offset + 6 + size]
        offset += 6 + size


def values(message, at):
    """One pgoutput tuple: its values and where it ends."""
    count, at, found = int.from_bytes(message[at:at + 2], "big"), at + 2, []
    for _ in range(count):
        kind, at = message[at:at + 1], at + 1
        if kind in (b"t", b"b"):
            size = int.from_bytes(message[at:at + 4], "big")
            found.append(message[at + 4:at + 4 + size].decode())
            at += 4 + size
        elif kind in (b"n", b"u"):
            found.append(None if kind == b"n" else ...)
        else:
            raise ValueError("unknown value")
    return found, at


def marker(message):
    """The lines of an OPEN or SEAL message, or None."""
    prefix, _, body = message[10:].partition(b"\0")
    lines = body[4:].split(b"\n")
    good = message[:2] == b"M\x01" and prefix == b"tyn" and len(lines) > 4 and lines[0] == b"tyn-marker/1"
    return lines if good else None


def raw_updates(data, attempt):
    """The ids the raw stream updates to status 3, or None when it is not that whole drill."""
    transactions, current, orders, ids = [], None, None, []
    for message in messages(data):
        kind = message[:1]
        if kind == b"B" and current is None:
            current = []
        elif kind == b"R":
            relation = message[5:].split(b"\0")
            if relation[:2] == [b"public", b"orders"]:
                orders = message[1:5]
        elif current is None:
            return None
        elif kind == b"C":
            transactions.append(current)
            current = None
        elif kind == b"M":
            current.append(marker(message))
        elif kind == b"U" and message[1:5] == orders:
            at = 5
            if message[at:at + 1] in (b"O", b"K"):
                at = values(message, at + 1)[1]
            if message[at:at + 1] != b"N":
                return None
            new = values(message, at + 1)[0]
            if new[1] != "3":
                return None
            ids.append(new[0])
            current.append("row")
        elif kind not in (b"Y", b"O"):
            return None  # an insert, delete, truncate or an update of another table
    ends = [transactions[0], transactions[-1]] if len(transactions) > 1 and current is None else []
    if [len(tx) for tx in ends] != [1, 1] or not all(isinstance(tx[0], list) for tx in ends):
        return None
    first, last = ends[0][0], ends[1][0]
    if (first[1], last[1]) != (b"OPEN", b"SEAL") or first[2:] != last[2:] or first[2] != attempt.encode() \
            or any(event != "row" for tx in transactions[1:-1] for event in tx):
        return None
    return ids


def full(folder, run):
    # The product reader is capped below this read: it has to refuse, and the raw read holds every row.
    if run["exit_code"] == 0 or run["capture"] is not None:
        return "mismatch"
    ids = raw_updates((folder / run["copy"]).read_bytes(), run["attempt"])
    return "match" if ids is not None and len(ids) == len(set(ids)) == ROWS else "mismatch"


def limited(folder, run):
    capture = read_capture(folder, run)
    if run["exit_code"] == 0 or capture is not None and transactions(capture) is not None:
        return "mismatch"
    # The script had committed, and the failure for space is in the read, not in the script.
    if (folder / run["committed"]).read_text().strip() != str(ROWS):
        return "pending"
    lines = (folder / run["output"]).read_text(errors="replace").splitlines()
    failed = next((i for i, line in enumerate(lines) if any(text in line for text in NO_SPACE)), None)
    if failed is not None and SPILL.fullmatch(lines[failed]):
        # A spill of another slot's decoding would read the same, so tyn_ev must be the only one.
        if {found[1] for line in lines[:failed] if (found := DECODING.fullmatch(line))} == {"tyn_ev"}:
            return "match"
    for i in range(failed + 1 if failed is not None else len(lines), len(lines)):
        if "STATEMENT:" in lines[i]:
            statement = [lines[i]]
            for line in lines[i + 1:]:
                if not line.startswith("\t"):
                    break
                statement.append(line)
            return "match" if "pg_logical_slot_peek_binary_changes" in "\n".join(statement) else "pending"
    return "pending"


def bound(folder, drill):
    """Every capture names its own trial and the drill's seed, and no two files are the same."""
    states, digests = [], []
    for name in ("full", "limited", "control"):
        run = drill[name]
        for field in ("capture", "copy"):
            if run.get(field):
                digests.append(hashlib.sha256((folder / run[field]).read_bytes()).hexdigest())
        capture = read_capture(folder, run)
        if capture is None:
            continue
        for field, want in (("attempt", run["attempt"]), *drill["seed"].items()):
            states.append("pending" if not capture.get(field) or not want else
                          "match" if capture[field] == want else "mismatch")
    if set(drill["seed"]) != {"seed_id", "manifest_digest"} or not states:
        return "pending"
    if len(digests) != len(set(digests)):
        return "mismatch"
    return next((s for s in ("mismatch", "pending") if s in states), "match")


def control(folder, run, beside):
    if not (run["started_unix_ns"] < beside["ended_unix_ns"] and beside["started_unix_ns"] < run["ended_unix_ns"]):
        return "pending"  # it did not run beside the limited read
    if run["exit_code"] != 0 or not run["capture"]:
        return "mismatch"
    found = transactions(read_capture(folder, run))
    if found is None:
        return "mismatch"
    wrote = [(frame["old"]["row"][:2], frame["new"][:2]) for frame in updates(found)]
    other = any(frame["kind"] in ("insert", "delete", "truncate") for tx in found for frame in tx)
    return "match" if not other and wrote == [(["7", "0"], ["7", "1"])] else "mismatch"


def judge(folder):
    checks = {}
    try:
        drill = json.loads((folder / "quota.json").read_bytes())
        if drill["format"] != "tyn-s004-quota-drill/1":
            raise ValueError("format")
    except (OSError, ValueError, KeyError, TypeError):
        drill = {}
    steps = {
        "script": lambda: "match" if (folder / drill["script"]).read_text().strip() == SCRIPT else "pending",
        "full_read_keeps_every_row": lambda: full(folder, drill["full"]),
        "limited_read_is_incomplete": lambda: limited(folder, drill["limited"]),
        "control_trial_matches_k01": lambda: control(folder, drill["control"], drill["limited"]),
        "clone_full_around_control": lambda: "match" if all(
            drill[n]["write_error"] in REFUSED and type(drill[n]["available_bytes"]) is int
            and drill[n]["available_bytes"] >= 0 for n in FULL) else "pending",
        "captures_bound": lambda: bound(folder, drill),
        "three_attempts": lambda: "match" if len({drill[n]["attempt"] for n in ("full", "limited", "control")}) == 3
        else "pending",
        "measurements_recorded": lambda: "match" if all(
            type(drill["measurements"][n]) is int and drill["measurements"][n] > 0 for n in MEASURES) else "pending",
    }
    for name, step in steps.items():
        try:
            checks[name] = step()
        except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError):
            checks[name] = "pending"
    status = next((s for s in ("mismatch", "pending") if s in checks.values()), "match")
    return {"tool": "tyn-oracle/1", "judge": "s004-quota", "status": status, "checks": checks}


def main(argv):
    if argv == ["sql"]:
        print(COMMITTED_SQL)
        return EXIT["match"]
    if len(argv) != 1 or not pathlib.Path(argv[0]).is_dir():
        print("usage: judge_s004_quota.py sql | DIR", file=sys.stderr)
        return EXIT["usage"]
    result = judge(pathlib.Path(argv[0]))
    print(json.dumps(result))
    return EXIT[result["status"]]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
