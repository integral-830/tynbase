"""The paired producer against the real checker, with fake hosts and no server."""

import contextlib
import io
import itertools
import json
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

import accept_s002
import accept_s003
import paired_timing
from accept_baseline import compare

OLD, NEW = "b" * 40, "a" * 40
BINARY = b"earlier build"
ACCEPTED = (OLD, sha256(BINARY).hexdigest())


class PairedTiming(unittest.TestCase):
    def run_producer(self, root, benchmark, *extra, accepted=ACCEPTED):
        binary = root / "old"
        binary.write_bytes(BINARY)
        arguments = [benchmark, "--host", "H1", "--host-facts", str(root / "facts"),
                     "--baseline-binary", str(binary), "--accepted-baseline", *accepted, *extra]
        output = io.StringIO()
        with patch.object(paired_timing, "ROOT", root), contextlib.redirect_stdout(output):
            code = paired_timing.main(arguments)
        return code, Path(json.loads(output.getvalue())["receipt"])

    def checked(self, benchmark, path, count):
        record = {"benchmark": benchmark, "profile": "P1", "host": "H1", "versions": {"kernel": "fake"},
                  "sha": NEW, "binary_sha256": "c" * 64, "pending_checks": ["relative baseline"]}
        return compare(record, path, count, ACCEPTED), record

    def starts(self, root, fail_at=None):
        clock = itertools.count(1000, 1000)
        directories, calls = {}, []

        def helper(_remote, *parts, **_):
            if parts[0] == "_prepare_baseline":
                directories["baseline"] = parts[1]
                return ""
            if parts[0] == "_prepare":
                directories["candidate"] = parts[1]
                return json.dumps({"versions": {"kernel": "fake"}, "seed": {"file_sha256": "f"},
                                   "build": {"sha": NEW, "profile": "release", "binary_sha256": "c" * 64}})
            return "f\n"

        def run_once(remote, directory, script, label):
            calls.append(directory)
            if len(calls) == fail_at:
                raise RuntimeError("cell exited before readiness")
            remote.attempts.append({"submitted_ns": next(clock)})
            return {"attempt": f"{len(calls):032x}", "client_ready_ns": 100}, []

        with (patch.object(accept_s003, "preflight", return_value=("facts", NEW)),
              patch.object(accept_s003.Remote, "helper", helper),
              patch.object(accept_s003, "run_once", run_once)):
            code, path = self.run_producer(root, "BM-04.a", "--measured", "m", "--remote-root", "/r",
                                           "--seed", "s")
        return code, path, directories, calls

    def test_starts_receipt_is_accepted_by_the_checker(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, path, directories, calls = self.starts(Path(tmp))
            self.assertEqual(code, 0)
            self.assertEqual(calls, [directories[side] for pair in paired_timing.orders(accept_s003.STARTS)
                                     for side in pair])
            status, record = self.checked("BM-04.a", path, accept_s003.STARTS)
            self.assertEqual((status, record["relative_baseline"]["ratio"]), ("match", 1.0))

    def test_order_is_fixed_random_and_reversed_within_each_couple(self):
        chosen = paired_timing.orders(200)
        self.assertEqual(chosen, paired_timing.orders(200))
        self.assertTrue(all(second == first[::-1] for first, second in zip(chosen[::2], chosen[1::2])))
        self.assertEqual({first[0] for first in chosen[::2]}, {"baseline", "candidate"})

    def test_a_partial_run_is_never_usable(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, path, _, _ = self.starts(Path(tmp), fail_at=7)
            self.assertNotEqual(code, 0)
            self.assertEqual(json.loads(path.read_text())["status"], "unfinished")
            self.assertEqual(self.checked("BM-04.a", path, accept_s003.STARTS)[0], "pending")

    def test_builds_use_each_binary_and_the_load_to_stop_stamps(self):
        with tempfile.TemporaryDirectory() as tmp:
            clock = itertools.count(1000, 1000)
            used = []

            def release_build(directory, sha):
                (directory / "tynbase").write_bytes(b"new build")
                return {"binary_sha256": "c" * 64}

            def build(options, _directory, _dataset, sample):
                used.append(options.tynbase.read_bytes())
                sample["loaded_ns"] = next(clock)
                sample["stopped_ns"] = sample["loaded_ns"] + 100

            with (patch.object(accept_s002, "preflight", return_value=("facts", {"kernel": "fake"})),
                  patch.object(accept_s002, "clean_head", return_value=NEW),
                  patch.object(accept_s002, "release_build", release_build),
                  patch.object(accept_s002, "datasets", return_value=set()),
                  patch.object(accept_s002, "build", build),
                  patch.object(accept_s002, "cleanup", return_value="destroyed")):
                code, path = self.run_producer(Path(tmp), "BM-12.b")
            self.assertEqual(code, 0)
            self.assertEqual(used, [BINARY if side == "baseline" else b"new build"
                                    for pair in paired_timing.orders(accept_s002.BUILDS) for side in pair])
            self.assertEqual(self.checked("BM-12.b", path, accept_s002.BUILDS)[0], "match")

    def test_a_different_earlier_binary_stays_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            with (patch.object(accept_s002, "preflight", return_value=("facts", {})),
                  patch.object(accept_s002, "clean_head", return_value=NEW),
                  patch.object(accept_s002, "build") as build):
                code, path = self.run_producer(Path(tmp), "BM-12.b", accepted=(OLD, "d" * 64))
            self.assertNotEqual(code, 0)
            self.assertEqual(json.loads(path.read_text())["status"], "pending")
            build.assert_not_called()


if __name__ == "__main__":
    unittest.main()
