#!/usr/bin/env python3
"""Install the pinned PostgreSQL and Python on Ubuntu 24.04 amd64 and check every checksum first.

Usage: ci/install_pins.py [--python-only]
Prints the folder of the pinned Python as its last line.
"""
import hashlib
import pathlib
import platform
import subprocess
import sys
import tarfile
import tomllib
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
CACHE = ROOT / "target" / "pins"


def fetch(url, want):
    path = CACHE / urllib.parse.unquote(url.rsplit("/", 1)[1])
    if not path.exists():
        with urllib.request.urlopen(url, timeout=60) as r:
            path.write_bytes(r.read())
    if hashlib.sha256(path.read_bytes()).hexdigest() != want:
        path.unlink()
        sys.exit(f"install_pins: wrong checksum for {path.name}")
    return path


def main():
    pins = tomllib.loads((ROOT / "versions.toml").read_text())
    release = dict(line.rstrip().replace('"', "").split("=", 1) for line in open("/etc/os-release") if "=" in line)
    if (release["ID"], release["VERSION_ID"], platform.machine()) != (pins["os"]["name"], pins["os"]["version"], "x86_64"):
        sys.exit("install_pins: this is not the pinned system")
    CACHE.mkdir(parents=True, exist_ok=True)
    # The published list of the pinned Rust release must still be the one that was reviewed.
    fetch(pins["rust"]["channel_manifest"], pins["rust"]["sha256"])
    if "--python-only" not in sys.argv:
        pool = pins["postgresql"]["pool"]
        debs = [fetch(pool + urllib.parse.quote(name), sha) for name, sha in pins["postgresql"]["files"].items()]
        # The package would otherwise create and start a cluster of its own.
        subprocess.run(["sudo", "mkdir", "-p", "/etc/postgresql-common/createcluster.d"], check=True)
        subprocess.run(["sudo", "tee", "/etc/postgresql-common/createcluster.d/tyn.conf"], input=b"create_main_cluster = false\n",
                       stdout=subprocess.DEVNULL, check=True)
        subprocess.run(["sudo", "apt-get", "update", "-q"], check=True, stdout=subprocess.DEVNULL)
        subprocess.run(["sudo", "DEBIAN_FRONTEND=noninteractive", "apt-get", "install", "-y", "-q", "--no-install-recommends",
                        "--allow-downgrades", *map(str, debs)], check=True, stdout=sys.stderr)
        got = subprocess.run(["dpkg-query", "-W", "-f=${Version}", "postgresql-18"], check=True, capture_output=True, text=True).stdout
        if got != pins["postgresql"]["package"]:
            sys.exit(f"install_pins: installed {got}")
    entry = pins["python"]["linux-x86_64"]
    with tarfile.open(fetch(entry["url"].replace("+", "%2B"), entry["sha256"])) as tar:
        tar.extractall(CACHE, filter="data")
    folder = CACHE / "python" / "bin"
    version = subprocess.run([folder / "python3", "-V"], check=True, capture_output=True, text=True).stdout.split()[1]
    if version != pins["python"]["version"]:
        sys.exit(f"install_pins: Python is {version}")
    print(folder)


if __name__ == "__main__":
    main()
