#!/usr/bin/env python3
"""Read-only check of the data disk. It passes only if every condition is proven.

Usage: sudo python3 ci/device.py <approved name under /dev/disk/by-id>
Exit 0 the disk may be used, 1 refused. Nothing is written to any disk.
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

MIN_BYTES = 3_700_000_000_000  # the data disk of H1
REHEARSAL_BYTES = 10_000_000_000  # a rehearsal times nothing, so any spare disk will do
REHEARSAL_MARK = "tyn-rehearsal"  # written into the host facts, and refused by a real run
REDUCED_BYTES = 900_000_000_000  # the data disk of a reduced host: correctness only, never H1
REDUCED_MARK = "tyn-reduced"  # written into the host facts, and refused by a run that claims H1
NO_POOLS = "no pools available to import"


class Refused(Exception):
    pass


def system(cmd):
    done = subprocess.run(cmd, capture_output=True, text=True, timeout=120, env={**os.environ, "LC_ALL": "C"})
    return done.returncode, done.stdout, done.stderr


def walk(device):
    yield device
    for child in device.get("children", []):
        yield from walk(child)


def mounts(device):
    return [point for part in walk(device) for point in part["mountpoints"] if point]


def require(good, reason):
    if not good:
        raise Refused(reason)


def check(name, run=system, by_id="/dev/disk/by-id", swaps="/proc/swaps", sysfs="/sys/class/block", euid=None,
          min_bytes=MIN_BYTES):
    """Return the device path of an empty, unused disk, or raise."""
    # Without root a probe can report nothing for a disk it could not read.
    require((os.geteuid() if euid is None else euid) == 0, "not run as root")
    require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:+-]*", name) and not re.search(r"-part[0-9]+$", name),
            "the name is not the by-id name of a whole disk")
    link = Path(by_id, name)
    require(link.is_symlink(), "no disk has the approved by-id name")
    device = os.path.realpath(link)

    code, out, err = run(["lsblk", "-J", "-b", "-o", "NAME,PATH,TYPE,SIZE,RO,MOUNTPOINTS,FSTYPE,PTTYPE"])
    require(code == 0, f"lsblk failed: {err.strip()}")
    disks = json.loads(out)["blockdevices"]
    boot = [d["path"] for d in disks if "/" in mounts(d)]
    require(boot, "the boot disk cannot be told")
    found = [d for d in disks if d["path"] == device]
    require(len(found) == 1 and found[0]["type"] == "disk", "the name does not lead to one whole disk")
    disk = found[0]
    require(device not in boot, "this is the boot disk")
    require(not mounts(disk), "the disk holds a mounted part")
    require(not disk.get("children"), "the disk has partitions or is used by another device")
    require(disk["fstype"] is None and disk["pttype"] is None, "lsblk shows a signature")
    require(disk["ro"] is False, "the disk is read-only")
    require(not os.listdir(Path(sysfs, Path(device).name, "holders")), "another device holds the disk")
    used = [line.split()[0] for line in Path(swaps).read_text().splitlines()[1:]]
    require(device not in map(os.path.realpath, used), "the disk is used as swap")

    code, out, err = run(["wipefs", "--no-act", device])
    require(code == 0 and not out.strip() and not err.strip(), "wipefs shows a signature or failed")
    code, out, err = run(["blkid", "-p", device])
    # 2 means nothing found. Any other code, and any text, is a doubt.
    require(code == 2 and not out.strip() and not err.strip(), "blkid shows a signature or failed")
    code, out, err = run(["zpool", "import"])
    said = (out + err).strip()
    require((said == NO_POOLS and code in (0, 1)) or (not said and code == 0), "zpool import lists something or failed")
    require(disk["size"] >= min_bytes, f"the disk has {disk['size']} bytes, fewer than {min_bytes}")
    return device


def main(arguments):
    if len(arguments) != 1:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        print(f"device: {arguments[0]} is {check(arguments[0])}, empty and unused")
        return 0
    except Exception as error:  # a check that could not be made is a refusal too
        print(f"device: refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
