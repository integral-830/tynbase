#!/usr/bin/env python3
"""Install the pinned software on one of the two hosts. See docs/host.md.

Usage: sudo python3 ci/host_setup.py load
       sudo python3 ci/host_setup.py server --disk <by-id name> --listen <address> --load <address>

On the measured host it formats the disk named by --disk, and only if ci/device.py passes.
A disk with a signature is never touched, so a second run on the same disk refuses.
"""
import argparse
import ipaddress
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import device

ROOT = Path(__file__).resolve().parent.parent
MOUNT = Path("/mnt/tyn")
BIN = "/usr/lib/postgresql/18/bin"
FACTS = (["uname", "-srm"], ["cat", "/etc/os-release"], ["lscpu"], ["free", "-b"],
         ["lsblk", "-o", "NAME,MODEL,SERIAL,SIZE,MOUNTPOINTS,FSTYPE"], ["zpool", "version"],
         [f"{BIN}/postgres", "--version"], ["timedatectl"])


def system(cmd, **options):
    print("host_setup: " + " ".join(cmd), flush=True)
    return subprocess.run(cmd, check=True, stdin=subprocess.DEVNULL, **options)


def address(text):
    found = ipaddress.ip_address(text)
    if not found.is_private or found.is_unspecified:
        raise argparse.ArgumentTypeError("a private address of one host is needed")
    return found


def parse(arguments):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    roles = parser.add_subparsers(dest="role", required=True)
    roles.add_parser("load")
    server = roles.add_parser("server")
    server.add_argument("--disk", required=True)
    server.add_argument("--listen", required=True, type=address)
    server.add_argument("--load", required=True, type=address)
    return parser.parse_args(arguments)


def setup(options, run=system, check=device.check, mount=MOUNT, facts=ROOT / "target" / "host-facts.txt",
          user=os.environ.get("SUDO_USER")):
    def apt(*packages):
        run(["apt-get", "install", "-y", "-q", "--no-install-recommends", *packages])

    run(["systemctl", "disable", "--now", "apt-daily.timer", "apt-daily-upgrade.timer"])
    run(["apt-get", "update", "-q"])
    if options.role == "load":
        apt("git", "build-essential", "rustup")
        run([sys.executable, "-B", str(ROOT / "ci" / "install_pins.py")])
        as_user = ["runuser", "-u", user, "--"] if user else []
        if user:  # the build must be able to write target/
            run(["chown", "-R", f"{user}:", str(ROOT / "target")])
        version = tomllib.loads((ROOT / "versions.toml").read_text())["rust"]["version"]
        # The version is named because an older rustup does not read it from the tree.
        run([*as_user, "rustup", "toolchain", "install", version], cwd=ROOT)
        return

    # zpool is here only so that the device check can list pools. No pool is made.
    apt("zfsutils-linux")
    check(options.disk)  # refuse before anything else is installed
    run([sys.executable, "-B", str(ROOT / "ci" / "install_pins.py")])
    disk = f"/dev/disk/by-id/{options.disk}"
    check(options.disk)  # and again right before the only destructive command
    # No -F: mkfs itself also refuses when it sees a file system and cannot ask.
    run(["mkfs.ext4", "-q", "-L", "tyn-data", disk])
    run(["mkdir", "-p", str(mount)])
    run(["mount", disk, str(mount)])
    data = mount / "pg"
    run(["install", "-d", "-o", "postgres", "-g", "postgres", "-m", "700", str(data)])
    postgres = ["runuser", "-u", "postgres", "--"]
    run([*postgres, f"{BIN}/initdb", "-D", str(data), "-E", "UTF8", "--locale=C"])
    hosts = f"{options.load}/{options.load.max_prefixlen}"
    # No password is stored anywhere. Only the load host may connect from the network.
    (data / "pg_hba.conf").write_text(f"local all postgres peer\nhost all all {hosts} trust\n")
    with open(data / "postgresql.conf", "a", encoding="utf-8") as config:
        config.write(f"\nlisten_addresses = '{options.listen}'\nmax_prepared_transactions = 4\n")
    run([*postgres, f"{BIN}/pg_ctl", "-D", str(data), "-l", str(data / "server.log"), "-w", "start"])
    facts.parent.mkdir(parents=True, exist_ok=True)
    with open(facts, "w", encoding="utf-8") as out:
        for cmd in FACTS:
            out.write(f"$ {' '.join(cmd)}\n")
            out.flush()
            run(cmd, stdout=out)
    print(f"host_setup: copy {facts} to the load host")


if __name__ == "__main__":
    chosen = parse(sys.argv[1:])
    if os.geteuid() != 0:
        sys.exit("host_setup: needs root")
    try:
        setup(chosen)
    except (device.Refused, OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"host_setup: stopped: {error}")
