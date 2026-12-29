"""The control and undo judges on fabricated facts. No server."""
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import judge_s004_drills as j  # noqa: E402


def catalog():
    trigger = lambda kind, old, new: {"type": kind, "enabled": "A", "old": old, "new": new, "schema": "cap",
                                      "version": f"trigger:{kind}", "xmin": "5"}
    return {"wal_level": "replica", "agent_uses_schema": False,
            "relations": [{"name": "public.orders", "triggers": [
                trigger(4, None, "n"), trigger(8, "o", None), trigger(16, "o", "n"), trigger(32, None, None)]}],
            "functions": [{"definer": True, "config": ["search_path=pg_catalog, pg_temp"], "agent_owns": False,
                           "agent_executes": False, "version": "function:1", "xmin": "5"}],
            "tables": [{"agent_owns": False, "agent_reaches": False, "version": "table:2", "xmin": "5"}]}


def ledger(kind):
    return {"format": "tyn-s004-controls/1", "schema": "cap", "after_k02": j.K02[kind],
            "entries_after_rollback": 0}


def seed_record():
    versions = {f"trigger:{n}": "5" for n in (4, 8, 16, 32)} | {"function:1": "5", "table:2": "5"}
    return {"format": "tyn-s004-seed-record/1", "manifest_digest": "m", "catalog_versions": versions}


class Drills(unittest.TestCase):
    def folder(self, files):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        for name, value in files.items():
            path = pathlib.Path(temp.name) / name
            path.parent.mkdir(exist_ok=True)
            path.write_text(json.dumps(value))
        return pathlib.Path(temp.name)

    def controls(self, change=lambda catalog, ledger, record: None):
        files = {}
        for kind in j.KINDS:
            files[f"{kind}/catalog.json"], files[f"{kind}/ledger.json"] = catalog(), ledger(kind)
            files[f"{kind}/seed-record.json"], files[f"{kind}/manifest.json"] = seed_record(), {"manifest_digest": "m"}
        change(files["key/catalog.json"], files["key/ledger.json"], files["key/seed-record.json"])
        return j.judge("controls", j.controls(self.folder(files)))["status"]

    def test_controls(self):
        self.assertEqual(self.controls(), "match")
        for change in (lambda c, l: c["relations"][0]["triggers"].pop(),
                       lambda c, l: c["relations"][0]["triggers"][0].update(enabled="O"),
                       lambda c, l: c["relations"][0]["triggers"][2].update(type=17),
                       lambda c, l: c["functions"][0].update(agent_executes=True),
                       lambda c, l: c["functions"][0].update(config=None),
                       lambda c, l: c.update(wal_level="logical"),
                       lambda c, l: l.update(after_k02=[["7"]]),
                       lambda c, l: c["tables"][0].update(agent_reaches=True),
                       lambda c, l: c["tables"][0].update(agent_owns=True)):
            self.assertEqual(self.controls(lambda c, l, r, change=change: change(c, l)), "mismatch")
        self.assertEqual(self.controls(lambda c, l, r: r["catalog_versions"].pop("table:2")), "mismatch")
        self.assertEqual(self.controls(lambda c, l, r: r.update(manifest_digest="other")), "pending")
        self.assertEqual(j.judge("controls", j.controls(self.folder({})))["status"], "pending")

    def test_an_applications_own_trigger_is_not_a_capture_trigger(self):
        # As public.n23_bump: a row trigger whose function is outside the ledger's schema, in no record.
        bump = {"type": 17, "enabled": "O", "old": None, "new": None, "schema": "public",
                "version": "trigger:16451", "xmin": "5"}

        def application(catalog, ledger, record):
            catalog["relations"][0]["triggers"].append(dict(bump))

        self.assertEqual(self.controls(application), "match")
        for change in (lambda c, r: r["catalog_versions"].pop("trigger:4"),
                       lambda c, r: r["catalog_versions"].update({"trigger:8": "6"}),
                       # A covered table with only the application's trigger has no capture.
                       lambda c, r: c["relations"].append({"name": "public.n23_orders", "triggers": [dict(bump)]})):
            def both(catalog, ledger, record, change=change):
                application(catalog, ledger, record)
                change(catalog, record)

            self.assertEqual(self.controls(both), "mismatch")

    def test_key_ledger_needs_the_old_and_the_new_key_of_every_update(self):
        for entries in (["7", "8", "8", "8", "8"], ["7", "7", "8", "8", "8"], ["7", "8", "8"], ["7", "8"]):
            change = lambda c, l, r, e=entries: l.update(after_k02=[[key] for key in e])
            self.assertEqual(self.controls(change), "mismatch", entries)

    def test_capture_off(self):
        files = {"settings.json": {"wal_level": "replica", "slots": 0, "publications": 0},
                 "rows.json": [["7", "1"], ["8", "0"], ["9", None]],
                 "undo.json": {"dataset_present": False, "postmaster_alive": False, "socket_entries": []}}
        self.assertEqual(j.judge("u", j.capture_off(self.folder(files)))["status"], "match")
        files["settings.json"]["slots"] = 1
        self.assertEqual(j.judge("u", j.capture_off(self.folder(files)))["status"], "mismatch")

    def test_after_undo_rows(self):
        files = {"build.json": {"sha": "25854de0"}}
        files.update({f"{case.lower()}-rows.json": j.final_rows(case) for case in ("K01", "K02")})
        folder = self.folder(files)
        self.assertEqual(j.judge("a", j.after_undo_rows(folder, "25854de"))["status"], "match")
        self.assertEqual(j.judge("a", j.after_undo_rows(folder, "aaaaaaa"))["status"], "mismatch")
        (folder / "k02-rows.json").unlink()
        self.assertEqual(j.judge("a", j.after_undo_rows(folder, "25854de"))["status"], "pending")
        self.assertEqual(j.final_rows("K02"), [["7", "1"], ["8", "0"], ["9", None]])


if __name__ == "__main__":
    unittest.main()
