"""The signature check against keys and signatures that openssl makes here."""
import hashlib
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import check_seed_signature as c  # noqa: E402


def openssl(*args):
    return subprocess.run(["openssl", *args], capture_output=True, check=True, timeout=60).stdout


class Signature(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        folder = pathlib.Path(temp.name)
        private = folder / "private.pem"
        try:
            openssl("genpkey", "-algorithm", "ed25519", "-out", private)
            public = openssl("pkey", "-in", private, "-pubout", "-outform", "DER")[-32:]
            self.manifest, self.trusted = folder / "seed.json", folder / "trusted"
            self.manifest.write_bytes(b'{"format":"tyn-seed/1"}')
            signed = folder / "raw.sig"
            openssl("pkeyutl", "-sign", "-inkey", private, "-rawin", "-in", self.manifest, "-out", signed)
        except (OSError, subprocess.CalledProcessError):
            self.skipTest("this openssl has no Ed25519 pkeyutl")
        self.trusted.write_text(f"# test\n{public.hex()}\n")
        self.good = {"format": "tyn-seed-signature/1", "key": hashlib.sha256(public).hexdigest(),
                     "signature": signed.read_bytes().hex()}
        self.sign(self.good)

    def sign(self, value):
        path = self.manifest.with_name("seed.json.sig")
        path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")))

    def reason(self):
        return c.check(self.manifest, self.trusted)

    def test_good_and_each_refusal(self):
        self.assertEqual(self.reason(), ("match", None))
        last = self.good["signature"][-2]
        self.sign({**self.good, "signature": self.good["signature"][:-2] + ("1" if last == "0" else "0")
                   + self.good["signature"][-1]})
        self.assertEqual(self.reason(), ("mismatch", "signature does not match"))
        self.sign({**self.good, "key": "0" * 64})
        self.assertEqual(self.reason(), ("mismatch", "unknown signing key"))
        self.sign({**self.good, "extra": 1})
        self.assertEqual(self.reason(), ("mismatch", "not a signature file"))
        self.sign(self.good)
        self.manifest.write_bytes(b'{"format":"tyn-seed/2"}')
        self.assertEqual(self.reason(), ("mismatch", "signature does not match"))
        self.manifest.with_name("seed.json.sig").unlink()
        self.assertEqual(self.reason(), ("mismatch", "no signature"))


if __name__ == "__main__":
    unittest.main()
