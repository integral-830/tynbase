"""Check a seed manifest's signature with openssl: python3 tools/oracle/check_seed_signature.py MANIFEST TRUSTED_KEYS

Independent of the product: the formats of the signing interface, and openssl for Ed25519.
Exit 0 match, 1 mismatch, 2 usage, 4 the check could not run.
"""
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import tempfile

# The DER prefix of an Ed25519 public key (RFC 8410).
PREFIX = bytes.fromhex("302a300506032b6570032100")


def check(manifest, trusted):
    """(status, reason)."""
    try:
        data = manifest.read_bytes()
        keys = [line for line in trusted.read_text().splitlines() if line.strip() and not line.startswith("#")]
        if not keys or not all(re.fullmatch(r"[0-9a-f]{64}", key) for key in keys):
            return "unfinished", "trusted keys cannot be read"
    except (OSError, UnicodeError):
        return "unfinished", "a file cannot be read"
    signature = manifest.with_name(manifest.name + ".sig")
    if not signature.is_file():
        return "mismatch", "no signature"
    try:
        raw = signature.read_bytes()
        found = json.loads(raw)
        if (raw != json.dumps(found, sort_keys=True, separators=(",", ":")).encode()
                or set(found) != {"format", "key", "signature"} or found["format"] != "tyn-seed-signature/1"
                or not re.fullmatch(r"[0-9a-f]{128}", found["signature"])):
            return "mismatch", "not a signature file"
    except (ValueError, TypeError):
        return "mismatch", "not a signature file"
    public = [bytes.fromhex(key) for key in keys if hashlib.sha256(bytes.fromhex(key)).hexdigest() == found["key"]]
    if not public:
        return "mismatch", "unknown signing key"
    with tempfile.TemporaryDirectory() as temp:
        folder = pathlib.Path(temp)
        for name, content in (("key", PREFIX + public[0]), ("data", data), ("sig", bytes.fromhex(found["signature"]))):
            (folder / name).write_bytes(content)
        try:
            run = subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-keyform", "DER", "-inkey",
                                  folder / "key", "-rawin", "-in", folder / "data", "-sigfile", folder / "sig"],
                                 capture_output=True, text=True, timeout=60)
        except (OSError, subprocess.TimeoutExpired):
            return "unfinished", "openssl did not run"
    if run.returncode == 0:
        return "match", None
    if "Signature Verification Failure" in run.stdout + run.stderr:
        return "mismatch", "signature does not match"
    return "unfinished", "openssl could not check"


def main(argv):
    if len(argv) != 2:
        print("usage: check_seed_signature.py MANIFEST TRUSTED_KEYS", file=sys.stderr)
        return 2
    status, reason = check(pathlib.Path(argv[0]), pathlib.Path(argv[1]))
    print(json.dumps({"tool": "tyn-oracle/1", "judge": "seed-signature", "status": status, "reason": reason}))
    return {"match": 0, "mismatch": 1, "unfinished": 4}[status]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
