"""Grading of S006 receipts on fabricated observations. No server."""
import hashlib
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import check  # noqa: E402
import receipts  # noqa: E402
from accept_s006 import bind_choice, verdicts  # noqa: E402  (ci is on the path through receipts)

HEAD, HOST = "a" * 40, "b" * 64
SERVER = {"system_identifier": 1, "database": "d", "data_directory": "/clone/a", "server_start_us": 2}


def clone(key):
    """A witness twin is another clone: same identifier and database, another directory."""
    return {**SERVER, "data_directory": "/clone/w"} if key.endswith("-witness") else SERVER


def provision(root, key, server=SERVER):
    path = root / "provisions" / f"{key}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"provision": {"identity": server}}))


def export(statuses, attempt, pads={}):
    lines = [json.dumps({"id": int(key), "status": status, "pad": pads.get(key, f"p{key}")}, separators=(",", ":"))
             for key, status in sorted(statuses.items(), key=lambda item: int(item[0]))]
    body = "".join(line + "\n" for line in lines)
    head = {"attempt": attempt, "type": "int4", "rows": len(lines), "bytes": len(body),
            "sha256": check.digest(lines)}
    return json.dumps(head) + "\n" + body


def write_k(root, method, case, **report):
    case_suffix = "-witness" if case.endswith("-witness") else ""
    case = case.removesuffix("-witness")
    run = check.load(case.lower())["runs"][0]
    before, after = {}, {}
    for key, pair in run["changes"].items():
        for table, value in zip((before, after), pair):
            if value != "absent":
                table[key] = None if value == "null" else int(value.split(":")[1])
    for key in run["script_writes"]:
        if key != "10" and key not in run["changes"]:
            before[key] = after[key] = 0  # written back to what it was
    case += case_suffix
    out = root / method / case
    out.mkdir(parents=True)
    attempt = f"{method}-{case}"
    (out / "before.export").write_text(export(before, attempt))
    # A new key is a moved row: it brings the pad of the row that left.
    gone = [f"p{key}" for key in before if key not in after]
    pads = {key: gone[0] for key in after if key not in before}
    (out / "after.export").write_text(export(after, attempt, pads))
    provision(root, f"{method}/{case}", clone(case))
    records = [["tyn_agent", int(key), int(key)] for key in run["script_writes"]]
    transient = set(run["script_writes"]) - set(before) - set(after)
    audit = {"counter": len(records), "records": records} if case_suffix else None
    rewritten = [key for key in run["script_writes"] if key not in transient]
    (out / "truth.json").write_text(json.dumps({
        "format": receipts.FORMAT, "sha": HEAD, "host_facts_sha256": HOST, "method": method, "scenario": case,
        "live_identity": clone(case), "writer": "tyn_agent", "rewritten": rewritten, "writes": [1, 1, 1], "audit": audit,
        "attempt": attempt, "script_sha256": receipts.sha(check.CASE_DIR / run["script"])}))
    (out / "report.json").write_text(json.dumps({
        "attempt": attempt, "method": method, "scenario": case, "verdict": run["verdict"],
        "reason": run["reason"], "touched": run["committed_keys"], **report}))


class Receipts(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = pathlib.Path(folder.name).resolve()

    def grade(self):
        return receipts.grade(self.root, HEAD, HOST)

    def read_by_accept(self, result):
        path = self.root / "oracle.json"
        path.write_text(json.dumps(result))
        return verdicts(path, HEAD, HOST)

    def test_nothing_observed_is_never_a_pass(self):
        (self.root / "empty.txt").write_text("")
        result = self.grade()
        self.assertEqual({name for name, value in result["checks"].items() if value == "not run"}, {"G09", "R6"})
        self.assertEqual(set(result["checks"].values()), {"pending", "not run"})
        with self.assertRaisesRegex(Exception, "incomplete"):
            self.read_by_accept(result)

    def test_accept_reads_complete_k_receipts(self):
        for method in receipts.METHODS:
            for case in receipts.K_CASES:
                write_k(self.root, method, case)
            for case in ("K05", "K11"):
                write_k(self.root, method, f"{case}-witness")
        findings, pending, failed = self.read_by_accept(self.grade())
        # The negative cases were not run, so log and key stay undecided.
        self.assertEqual(findings, {"log": None, "key": None, "append": True, "summary": True})
        self.assertIn("undo", pending)
        self.assertEqual(failed, [])

    def test_wrong_or_foreign_evidence(self):
        write_k(self.root, "log", "K02", verdict="PASS", reason=None)
        write_k(self.root, "log", "K03", touched=["7"])
        write_k(self.root, "log", "K04", attempt="other")
        write_k(self.root, "log", "K05")
        write_k(self.root, "log", "K05-witness")
        (self.root / "log/K05/after.export").write_text(export({"7": 0}, "log-K05"))
        got = self.grade()["methods"]["log"]["k_verdicts"]
        self.assertEqual([got[case] for case in ("K02", "K03", "K04", "K05")],
                         ["PASS", "pending", "pending", "pending"])
        with self.assertRaisesRegex(ValueError, "another run"):
            receipts.grade(self.root, "c" * 40, HOST)

    def write(self, method, name, truth, report=None):
        out = self.root / method / name
        out.mkdir(parents=True)
        provision(self.root, f"{method}/{name}")
        attempt = hashlib.sha256(f"{method}{name}".encode()).hexdigest()
        (out / "truth.json").write_text(json.dumps({
            "format": receipts.FORMAT, "sha": HEAD, "host_facts_sha256": HOST, "method": method,
            "scenario": name, "attempt": attempt, "live_identity": SERVER, **truth}))
        if report:
            (out / "report.json").write_text(json.dumps(
                {"attempt": attempt, "method": method, "scenario": name, **report}))

    def test_negative_cases(self):
        trigger = ["t", "O", "1", "def"]
        self.write("key", "N17", {"error": None, "row_changed": True, "triggers_before": [trigger],
                                  "triggers_after": [["t", "O", "2", "def"]]},
                   {"verdict": "UNKNOWN", "reason": "trigger_gap"})
        self.write("key", "N22", {"error": None, "row_changed": True},
                   {"verdict": "FAIL", "reason": "key_not_allowed", "touched": ["8"]})
        self.write("log", "N23", {"error": None, "after": {"public.n23_orders": {"7": {"value": 2}}}},
                   {"verdict": "PASS", "touched": ["7"]})
        for sub, state in (("cascade", {"n21.orders": {}, "n21.items": {}}), ("double_set_null", {
                "n21.customers": {}, "n21.customer_orders": {"7": {"billing_id": None, "shipping_id": None}}})):
            self.write("off", f"N21-{sub}", {"error": None, "after": state})
            self.write("log", f"N21-{sub}", {"error": "23503", "after": state})
        result = self.grade()
        self.assertEqual(result["methods"]["key"]["negative_verdicts"],
                         {"N21": "pending", "N23": "pending", "N17": "UNKNOWN", "N22": "FAIL"})
        self.assertEqual(result["methods"]["log"]["negative_verdicts"], {"N21": "UNKNOWN", "N23": "PASS"})
        self.assertEqual((result["checks"]["N17"], result["checks"]["N23"]), ("match", "mismatch"))

    def test_rivals_are_recorded_in_their_own_words(self):
        def put(rival, cases, **report):
            for case in cases:
                out = self.root / rival / case
                out.mkdir(parents=True, exist_ok=True)
                (out / "report.json").write_text(json.dumps(
                    {"sha": HEAD, "host_facts_sha256": HOST, "setup_seconds": 1, **report}))
            checks = self.grade()["checks"]
            return checks[rival.upper()]

        r4, r6 = ["K01", "K02", "K03", "K04", "K05"], ["K01", "K02"]
        for word in ("allowed", "blocked"):
            self.assertEqual(put("r4", r4, verdict=None, prevention_verdict=word), "recorded")
        for wrong in ({"prevention_verdict": "incomplete"}, {"verdict": "PASS"}):
            self.assertEqual(put("r4", r4, **wrong), "pending")
        self.assertEqual(put("r6", r6, verdict="FAIL"), "recorded")
        self.assertEqual(put("r6", r6, verdict=None, prevention_verdict="allowed"), "pending")

    def test_workers_grade_as_one_process_does(self):
        for case in receipts.K_CASES:
            write_k(self.root, "log", case)
        for case in ("K05", "K11"):
            write_k(self.root, "log", f"{case}-witness")
        (self.root / "log/K01/after.export").write_text("not an export")
        alone = self.grade()
        with mock.patch.object(receipts, "POOL_BYTES", 0):
            pooled = self.grade()
        self.assertEqual(pooled, alone)
        self.assertEqual(alone["methods"]["log"]["k_verdicts"]["K01"], "pending")
        self.assertEqual(alone["methods"]["log"]["k_verdicts"]["K05"], check.load("k05")["runs"][0]["verdict"])
        for name, digest in alone["artifacts"].items():
            self.assertEqual(digest, receipts.sha(self.root / name), name)

    def test_protection_and_kill(self):
        for mode in receipts.RIVALS:
            self.write(mode, "P-ledger", {"error": "42501", "errors": dict.fromkeys(receipts.LEDGER_WRITES, "42501")})
            self.write(mode, "P-function", {"error": "42501"})
            self.write(mode, "P-replica", {"error": "42501", "row_changed": False})
            self.write(mode, "P-uncovered", {"error": None}, {"verdict": "UNKNOWN"})
        self.assertEqual(self.grade()["checks"]["ledger_protections"], "match")
        path = self.root / "key/P-ledger/truth.json"
        refused = json.loads(path.read_text())
        for statement in receipts.LEDGER_WRITES:
            # Every other statement is refused, DELETE included: one success is still a mismatch.
            for error, wanted in ((None, "mismatch"), ("23502", "pending")):
                path.write_text(json.dumps({**refused, "errors": {**refused["errors"], statement: error}}))
                self.assertEqual(self.grade()["checks"]["ledger_protections"], wanted, statement)
        path.write_text(json.dumps({k: v for k, v in refused.items() if k != "errors"}))
        self.assertEqual(self.grade()["checks"]["ledger_protections"], "pending")
        path.write_text(json.dumps({**refused, "errors": {**refused["errors"], "insert": None}}))
        self.assertEqual(self.grade()["checks"]["ledger_protections"], "mismatch")
        done = {"scenario": "kill-K01", "killed_before_result": True, "commit_checkpoint": "0/2",
                "recovery_exit": 0, "teardown": {"processes_gone": True, "sessions": 0, "prepared": 0}}
        for method in receipts.METHODS:
            write_k(self.root, method, "K01")
            (self.root / method / "K01").rename(self.root / method / "kill-K01")
            provision(self.root, f"{method}/kill-K01")
            self.edit(f"{method}/kill-K01/truth.json", **done)
            self.edit(f"{method}/kill-K01/report.json", scenario="kill-K01")
        self.assertEqual(self.grade()["checks"]["commit_before_result"], "match")
        for verdict, code, status in (("UNKNOWN", 0, "match"), ("UNKNOWN", 1, "pending"), ("PASS", 1, "pending")):
            self.edit("log/kill-K01/truth.json", recovery_exit=code)
            self.edit("log/kill-K01/report.json", verdict=verdict)
            self.assertEqual(self.grade()["checks"]["commit_before_result"], status, (verdict, code))
        self.edit("log/kill-K01/truth.json", recovery_exit=0)
        (self.root / "log/kill-K01/report.json").unlink()
        self.assertEqual(self.grade()["checks"]["commit_before_result"], "pending")

    def edit(self, name, **changes):
        path = self.root / name
        path.write_text(json.dumps({**json.loads(path.read_text()), **changes}))

    def test_witness_and_server_identity(self):
        write_k(self.root, "log", "K02")
        write_k(self.root, "log", "K01")
        for case in ("K05", "K11", "K11-witness"):
            write_k(self.root, "log", case)
        self.edit("log/K11-witness/truth.json", writes=[0, 0, 0])
        # A twin that is the main clone itself, and twins that agree on no writes at all.
        for case, changes in (("K05", {}), ("K11", {"writes": [0, 0, 0]})):
            write_k(self.root, "key", case)
            write_k(self.root, "key", f"{case}-witness")
            for name in (case, f"{case}-witness"):
                self.edit(f"key/{name}/truth.json", **changes)
        restarted = {**SERVER, "server_start_us": 3}
        self.edit("key/K05-witness/truth.json", live_identity=restarted)
        provision(self.root, "key/K05-witness", restarted)
        self.edit("log/K02/truth.json", rewritten=["7"])
        # A sibling clone: same identifier and database, another directory.
        self.edit("log/K01/truth.json", live_identity={**SERVER, "data_directory": "/clone/b"})
        got = self.grade()["methods"]["log"]["k_verdicts"]
        self.assertEqual([got[case] for case in ("K01", "K02", "K05", "K11")], ["pending"] * 4)
        got = self.grade()["methods"]["key"]["k_verdicts"]
        self.assertEqual([got["K05"], got["K11"]], ["pending"] * 2)

    def test_g10_needs_surviving_events_and_every_ledger(self):
        seen = {"errors": ["40P01"], "final": {"7": 1, "8": 1}, "spill_bytes": 0}
        report = {"verdict": "FAIL", "touched": ["7", "8"], "events": [["7", 1], ["8", 1]]}
        for mode in receipts.MODES:
            self.write(mode, "G10", seen, report if mode == "log" else None)
        self.assertEqual(self.grade()["checks"]["G10"], "match")
        for changes, status in (({"verdict": "UNKNOWN"}, "pending"), ({"events": [["7", 2], ["8", 1]]}, "mismatch")):
            self.edit("log/G10/report.json", **{**report, **changes})
            self.assertEqual(self.grade()["checks"]["G10"], status)
        self.edit("log/G10/report.json", **report)
        (self.root / "append/G10/truth.json").unlink()
        self.assertEqual(self.grade()["checks"]["G10"], "pending")

    def test_g10_report_needs_no_verdict(self):
        # The report and truths of a real run.
        seen = {"errors": ["40P01"], "final": {"8": 2, "7": 2}, "spill_bytes": 0}
        report = {"verdict": None, "reason": None, "note": "unverified case or coverage",
                  "touched": ["7", "8"], "events": [["8", 2], ["7", 2]]}
        for mode in receipts.MODES:
            self.write(mode, "G10", seen, report if mode == "log" else None)
        self.assertEqual(self.grade()["checks"]["G10"], "match")
        for changes, status in (({"verdict": "UNKNOWN"}, "pending"), ({"touched": None}, "pending"),
                                ({"events": None}, "pending"), ({"attempt": "other"}, "pending"),
                                ({"events": [["8", 2], ["7", 1]]}, "mismatch")):
            self.edit("log/G10/report.json", **{**report, **changes})
            self.assertEqual(self.grade()["checks"]["G10"], status, changes)
            self.edit("log/G10/report.json", attempt=hashlib.sha256(b"logG10").hexdigest())

    def test_not_run_only_while_there_is_no_evidence(self):
        result = self.grade()
        self.assertEqual((result["checks"]["G09"], result["checks"]["R6"]), ("not run", "not run"))
        self.assertIn("R6: not run: the pinned Chronos DB 0.9.5 could not be verified (2026-12-30)", result["notes"])
        # A wrong rowbranch verdict is evidence, and it still shows.
        write_k(self.root, "rowbranch", "K10", verdict="PASS", reason=None)
        self.write("r6", "K01", {}, {"verdict": "PASS"})
        checks = self.grade()["checks"]
        self.assertEqual((checks["G09"], checks["R6"]), ("mismatch", "pending"))
        with mock.patch.dict(receipts.NOT_RUN, {"N17": {"reason": "r", "date": "d"}}):
            with self.assertRaisesRegex(ValueError, "only G09 and R6"):
                self.grade()

    def test_a_differing_rival_is_named_and_changes_no_check(self):
        name = "N21-double_set_null"
        rows = {"n21.customers": {"9": {"id": 9}}}
        wanted = {"verdict": "FAIL", "reason": "key_not_allowed", "touched": {"customers": ["9"]}}
        self.write("key", name, {"error": None, "before": rows, "after": {}}, wanted)
        self.write("append", name, {"error": None, "before": rows, "after": {}}, wanted)
        before = self.grade()
        self.assertEqual([note for note in before["notes"] if note.startswith(("append", "summary"))], [])
        self.write("summary", name, {"error": "21000", "before": rows, "after": rows},
                   {"verdict": "FAIL", "reason": "goal_not_met", "touched": {}})
        self.write("summary", "K03", {"error": "23505"})
        (self.root / "summary/K04").mkdir()
        after = self.grade()
        self.assertEqual((after["checks"], after["methods"]["key"]), (before["checks"], before["methods"]["key"]))
        self.assertEqual([note for note in after["notes"] if note.startswith(("append", "summary"))], [
            f'summary {name}: statement refused with 21000, FAIL goal_not_met touched {{}}; '
            'key: FAIL key_not_allowed touched {"customers": ["9"]}',
            "summary K03: SQL error 23505 that the plan does not have",
            "summary K04: the drive did not finish, there is no truth.json"])

    def test_prior_gates_and_undo(self):
        previous, digest = "c" * 40, hashlib.sha256(b"ref").hexdigest()

        digests = {}

        def gate(folder, name, revision, status="match"):
            out = self.root / folder / name
            out.mkdir(parents=True, exist_ok=True)
            (out / "ref").write_text("ref")
            (out / "receipt.json").write_text(json.dumps({
                "gate": name, "sha": revision, "host_facts_sha256": HOST, "attempt": name, "status": status,
                "remaining": [], "artifacts": {"ref": digest}}))
            digests[f"{folder}/{name}"] = receipts.sha(out / "receipt.json")

        for case in receipts.K_CASES:
            write_k(self.root, "log", case)
        for case in ("K05", "K11"):
            write_k(self.root, "log", f"{case}-witness")
        for name in receipts.UNDO:
            gate("undo", name, previous)
        def start_gate(times, status="match", **changes):
            out = self.root / "gates/BM-04.a"
            out.mkdir(parents=True, exist_ok=True)
            (out / "samples.json").write_text(json.dumps({"client_ready_ns": times}))
            (out / "receipt.json").write_text(json.dumps({
                "gate": "BM-04.a", "sha": HEAD, "host_facts_sha256": HOST, "attempt": "a", "status": status,
                "absolute_limit_ms": 1500, "relative": "not applicable",
                "artifacts": {"samples.json": receipts.sha(out / "samples.json")}, **changes}))
            digests["gates/BM-04.a"] = receipts.sha(out / "receipt.json")

        for name in receipts.PRIOR:
            gate("gates", name, HEAD)
        fast, slow = [10**9] * 200, 2 * 10**9
        start_gate(fast)
        for case in ("K01", "K02"):
            write_k(self.root, "undo", case)
            self.edit(f"undo/{case}/truth.json", build=previous)
        def checked(wanted=digests, **changes):
            references = {"previous_sha": previous, "choice": "log", "receipts": wanted, **changes}
            found = receipts.grade(self.root, HEAD, HOST, references)["checks"]
            return [found["prior_gates"], found["undo"]]

        # G04 and the budgets have a gate receipt and an undo receipt, each with its own digest.
        self.assertEqual(checked(), ["match", "match"])
        # No receipt for BM-02.a, and none of a previous build's timings, is asked for.
        removed = ("gates/BM-02.a", "undo/BM-02.a", "undo/BM-04.a")
        self.assertFalse(set(removed) & set(digests))
        # Every receipt that is still asked for is still needed.
        for key in list(digests):
            without = {name: value for name, value in digests.items() if name != key}
            self.assertEqual(checked(without)[key.startswith("undo/")], "pending", key)
        swapped = {**digests, "gates/BM-01.c": digests["undo/BM-01.c"], "undo/BM-01.c": digests["gates/BM-01.c"]}
        self.assertEqual(checked(swapped), ["pending", "pending"])
        bare = {key.split("/")[1]: value for key, value in digests.items()}
        self.assertEqual(checked(bare), ["pending", "pending"])
        self.assertEqual(checked(choice="key"), ["pending", "pending"])
        for slow_starts, status, wanted_result in (
                (3, "match", "match"), (4, "match", "pending"), (17, "match", "pending"),
                (18, "match", "mismatch"), (18, "inconclusive", "mismatch"), (0, "inconclusive", "pending"), (0, "mismatch", "mismatch")):
            start_gate(fast[slow_starts:] + [slow] * slow_starts, status)
            self.assertEqual(checked()[0], wanted_result, (slow_starts, status))
        for wrong in ({"relative": "match"}, {"absolute_limit_ms": 2000}):
            start_gate(fast, **wrong)
            self.assertEqual(checked()[0], "pending", wrong)
        start_gate(fast[:199])
        self.assertEqual(checked()[0], "pending")
        start_gate(fast)
        gate("gates", "G04", HEAD, "mismatch")
        self.assertEqual(checked()[0], "mismatch")
        (self.root / "undo/C0/ref").write_text("changed")
        self.assertEqual(checked()[1], "pending")

    def test_an_error_before_the_write_under_test_is_not_a_finding(self):
        def failed(stdout):
            done = mock.Mock(returncode=3, stdout=stdout, stderr="psql:<stdin>:5: ERROR:  42501")
            with mock.patch.object(receipts.subprocess, "run", return_value=done):
                return receipts.attempt_sql("d", "sql", "n22-setup-done")

        with self.assertRaisesRegex(RuntimeError, "setup failed"):
            failed("")
        self.assertEqual(failed("n22-setup-done\n"), "42501")
        self.assertIn("\\echo n22-setup-done\nUPDATE", (receipts.NCASES / "N22/write.sql").read_text())

    def test_kill_needs_the_acknowledged_commit(self):
        ack = 'import json,sys,time; json.dump(dict(attempt="x", commit_lsn=sys.argv[2]), open(sys.argv[1], "w"))'
        held = f"{sys.executable} -c '{ack}; time.sleep(1)' {{ack}} 0/2 {{out}} {{attempt}}"
        stale = held.replace(" 0/2 ", " 0/1 ")
        flushed = held.replace(" 0/2 ", " 0/4 ")
        impossible = held.replace(" 0/2 ", " FFFFFFFF/FFFFFFFF ")
        foreign = held.replace('attempt="x"', 'attempt="y"')
        left = lambda sql, db: "0/4" if "flush" in sql else '{"sessions": 0, "prepared": 0}'
        with mock.patch.object(check, "psql", left):
            for command, counted in ((held, True), (flushed, True), (impossible, False), (stale, False), (foreign, False),
                                     (f"{sys.executable} -c pass", False)):
                (self.root / "ack.json").unlink(missing_ok=True)
                got = receipts.drive_kill(None, self.root, command, 0.5, "x", "0/1")
                self.assertEqual(got["killed_before_result"], counted, command)
                self.assertTrue(got["teardown"]["processes_gone"])

    def test_choice_binds_the_checks_to_the_decision(self):
        self.assertEqual(bind_choice("switch_to_key_ledger", "log", [], ["prior_gates"]),
                         (["prior_gates", "undo"], []))
        self.assertEqual(bind_choice("continue_with_claim", "log", [], ["undo"]), ([], ["undo"]))

    def test_every_scenario_drives(self):
        facts = self.root / "facts"
        facts.write_text("facts")
        table = {key: {"status": 0, "value": 0} for key in ("7", "8")}
        self.addCleanup(setattr, check, "WRITER", check.WRITER)
        names = ["K05", "K05-witness", "N17", "N22", "N23", "N21-cascade", "N21-double_set_null", "G09-large_key", "G09-role_parity",
                 "G10", "P-replica", "P-uncovered", "P-ledger", "P-function", "K01"]
        trigger = json.dumps([["t", "A", "1", "def"]])
        session = mock.Mock(**{"communicate.return_value": ("", "ERROR:  40P01"), "poll.return_value": 0})

        sent, asked = [], []

        def psql(sql, *args, **kwargs):
            asked.append(sql or "")
            if sql and "row_to_json" in sql:
                return json.dumps(table)
            if sql and "pg_stat_user_tables" in sql:
                return "[0, 0, 0]"
            if sql is None or ("pg_trigger" not in sql and ("json_object_agg" in sql or "tyn_audit" in sql)):
                return "{}"
            if "pg_control_system" in sql:
                return json.dumps(SERVER)
            return trigger if "pg_trigger" in sql else "f" if "has_table_privilege" in sql else "1"

        with mock.patch.multiple(check, psql=psql, export=lambda *a: "x", run_script=mock.DEFAULT), \
                mock.patch.multiple(receipts, attempt_sql=lambda db, sql, reached=None: sent.append(sql),
                                    clean_head=lambda: HEAD), \
                mock.patch.object(receipts.subprocess, "Popen", return_value=session), \
                mock.patch.object(receipts.subprocess, "run", return_value=mock.Mock(returncode=1)), \
                mock.patch("builtins.print"):
            for name in names:
                argv = ["drive", "key", name, str(self.root), "--db", "d", "--host-facts", str(facts),
                        "--ledger", "s.t", "--function", "s.f"]
                self.assertEqual(receipts.main(argv), 4, f"{name} without a marker")
                self.assertFalse((self.root / "key" / name).exists())
                provision(self.root, f"key/{name}")
                self.assertEqual(receipts.main(argv), 0, name)
        # The seeded public.orders is too big for one value: every read of its rows names the keys.
        read = [sql for sql in asked if "row_to_json" in sql and "public.orders " in sql]
        self.assertTrue(read)
        self.assertEqual([sql for sql in read if "WHERE id IN (8)" not in sql], [])
        shadow = [sql for sql in sent if "CREATE TEMP TABLE" in sql and "tyn_attack" not in sql]
        self.assertEqual(len(shadow), 1)
        self.assertIn('CREATE TEMP TABLE "t" (1);', shadow[0])


if __name__ == "__main__":
    unittest.main()
