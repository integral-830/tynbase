"""The quota drill judge on fabricated captures. No server."""
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import judge_s004_quota as j  # noqa: E402

j.ROWS = 3  # a small drill; the statement keeps the real count
MARK = [{"kind": "begin"}, {"kind": "message", "prefix": "tyn"}, {"kind": "commit", "end_lsn": "0/10"}]


def capture(ids, end="0/30", old="0", new="1"):
    rows = [{"kind": "update", "old": {"row": [str(i), old, "p"]}, "new": [str(i), new, "p"]} for i in ids]
    frames = MARK + [{"kind": "begin"}, *rows, {"kind": "commit", "end_lsn": "0/20"}]
    frames += MARK[:2] + [{"kind": "commit", "end_lsn": "0/30"}]
    return {"frames": frames, "seal_end": end}


ATTEMPT = "a" * 32
SEED = {"seed_id": "s", "manifest_digest": "m"}
LOG = ("ERROR:  could not write to file: Disk quota exceeded\nSTATEMENT:  COPY (SELECT data\n"
       "\tFROM pg_logical_slot_peek_binary_changes('tyn_ev')) TO STDOUT\n")
# The limited clone of the first real run, each line behind its epoch time stamp.
STARTED = '1767000000.001 LOG:  starting logical decoding for slot "tyn_ev"\n'
SPILLED = "1767000000.004 ERROR:  could not write to data file for XID 812: Disk quota exceeded\n"
FILLER = ('1767000000.005 PANIC:  could not write to log file "000000010000000000000094" at offset 7151616, '
          "length 8192: Disk quota exceeded\n")
REAL = ("1767000000.000 LOG:  connection authorized: user=tyn_control database=tyn_orders application_name=psql\n"
        + STARTED
        + "1767000000.002 DETAIL:  Streaming transactions committing after 0/94B9F290, reading WAL from 0/94B9F258.\n"
        "1767000000.002 LOG:  logical decoding found consistent point at 0/94B9F258\n"
        "1767000000.003 DETAIL:  There are no running transactions.\n" + SPILLED + FILLER)
OTHER = STARTED.replace("tyn_ev", "other")


def tuple_of(values):
    return len(values).to_bytes(2, "big") + b"".join(b"t" + len(v).to_bytes(4, "big") + v.encode() for v in values)


def stream(ids, status="3", attempt=ATTEMPT, extra=()):
    def mark(kind):
        body = "\n".join(["tyn-marker/1", kind, attempt, "1", "n"]).encode()
        return b"M\x01" + bytes(8) + b"tyn\0" + len(body).to_bytes(4, "big") + body

    relation = (7).to_bytes(4, "big")
    rows = [b"U" + relation + b"O" + tuple_of([str(i), "0"]) + b"N" + tuple_of([str(i), status]) for i in ids]
    messages = [b"B", mark("OPEN"), b"C", b"B", b"R" + relation + b"public\0orders\0f", *rows, *extra, b"C",
                b"B", mark("SEAL"), b"C"]
    body = b"".join(b"\0\1" + len(m).to_bytes(4, "big") + m for m in messages)
    return b"PGCOPY\n\xff\r\n\0" + bytes(8) + body + b"\xff\xff"


class Quota(unittest.TestCase):
    def run_judge(self, full=None, limited=None, control=None, log=LOG, committed="3", drop=(), **run):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        folder = pathlib.Path(temp.name)
        files = {"control.json": {**(control or capture([7])), "attempt": "c", **SEED}}
        if limited:
            files["limited.json"] = {"attempt": "b", **SEED, **limited}
        for name, value in files.items():
            (folder / name).write_text(json.dumps(value))
        (folder / "full.copy").write_bytes(full or stream([1, 2, 3]))
        (folder / "limited.log").write_text(log)
        (folder / "committed.txt").write_text(committed + "\n")
        (folder / "quota.sql").write_text(j.SCRIPT + "\n")
        times = {"started_unix_ns": 1, "ended_unix_ns": 9}
        drill = {"format": "tyn-s004-quota-drill/1", "script": "quota.sql", "seed": dict(SEED),
                 "full": {"attempt": ATTEMPT, "exit_code": 4, "capture": None, "copy": "full.copy"},
                 "limited": {"attempt": "b", "exit_code": 4, "output": "limited.log", "committed": "committed.txt",
                             "capture": "limited.json" if limited else None, **times},
                 "control": {"attempt": "c", "exit_code": 0, "capture": "control.json", **times},
                 **{name: {"write_error": "EDQUOT", "available_bytes": 0} for name in j.FULL},
                 "measurements": {name: 1 for name in j.MEASURES}}
        for name, value in run.items():
            drill[name].update(value)
        for name in drop:
            del drill[name]
        (folder / "quota.json").write_text(json.dumps(drill))
        return j.judge(folder)["status"]

    def test_the_plan_outcome_matches_also_with_a_prefix(self):
        self.assertEqual(self.run_judge(), "match")
        self.assertEqual(self.run_judge(limited=capture([1], end="0/99")), "match")

    def test_the_spill_of_the_only_decoding_proves_the_read_failed(self):
        self.assertEqual(self.run_judge(log=REAL), "match")
        self.assertEqual(self.run_judge(log=REAL.replace("Disk quota exceeded", "No space left on device")), "match")
        elsewhere = {
            "the filler first": REAL.replace(SPILLED, "") + SPILLED,
            "the script": REAL.replace(SPILLED, '1767000000.004 ERROR:  could not extend file "base/5/16384": '
                                                "Disk quota exceeded\n" + SPILLED),
            "WAL first": REAL.replace(SPILLED, FILLER + SPILLED),
            "not an ERROR": REAL.replace("ERROR:  could", "LOG:  could"),
            "quoted by a statement": REAL.replace(SPILLED, "\t" + SPILLED),
            "no decoding": REAL.replace(STARTED, ""),
            "decoding only afterwards": REAL.replace(STARTED, "") + STARTED,
            "another slot's decoding": REAL.replace(STARTED, OTHER),
            "another slot in between": REAL.replace(SPILLED, OTHER + SPILLED),
            "another slot before": OTHER + REAL,
            "no space error": REAL.replace("Disk quota exceeded", "Input/output error"),
        }
        for name, log in elsewhere.items():
            self.assertEqual(self.run_judge(log=log), "pending", name)

    def test_wrong_outcomes(self):
        for changes in ({"full": stream([1, 2])}, {"full": stream([1, 2, 2])}, {"full": stream([1, 2, 3], "1")},
                        {"full": stream([1, 2, 3], attempt="f" * 32)},
                        {"full": stream([1, 2, 3], extra=[b"D" + bytes(4)])},
                        {"limited": capture([1])},
                        {"control": capture([8])}, {"limited": {**capture([1], end="0/99"), "seed_id": "other"}}):
            self.assertEqual(self.run_judge(**changes), "mismatch", changes)

    def test_what_is_missing_is_pending(self):
        self.assertEqual(self.run_judge(log="connection refused"), "pending")
        self.assertEqual(self.run_judge(log=LOG.replace("pg_logical_slot_peek_binary_changes", "x")), "pending")
        self.assertEqual(self.run_judge(committed="1"), "pending")
        self.assertEqual(self.run_judge(full=stream([1, 2, 3])[:-4]), "pending")
        self.assertEqual(self.run_judge(limited={**capture([1], end="0/99"), "seed_id": None}), "pending")
        for name in ("full", "control", "measurements", "seed", *j.FULL):
            self.assertEqual(self.run_judge(drop=(name,)), "pending", name)
        self.assertEqual(self.run_judge(full_after_control={"write_error": None}), "pending")
        self.assertEqual(j.judge(pathlib.Path("/nonexistent"))["status"], "pending")


if __name__ == "__main__":
    unittest.main()
