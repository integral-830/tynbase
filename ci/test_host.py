"""Rehearsal of the device check and the host setup with fake disks and fake commands."""
import contextlib
import io
import json
import os
import pathlib
import tempfile
import unittest

import device
import host_setup

NAME = "nvme-Example_Disk_S1"
BIG = 3_750_000_000_000


def disk(path, **more):
    return {"name": path[5:], "path": path, "type": "disk", "size": BIG, "ro": False, "mountpoints": [None],
            "fstype": None, "pttype": None, **more}


class Fake(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.tmp = pathlib.Path(folder.name)
        (self.tmp / "by-id").mkdir()
        os.symlink("/dev/tyndata", self.tmp / "by-id" / NAME)
        (self.tmp / "sys" / "tyndata" / "holders").mkdir(parents=True)
        (self.tmp / "swaps").write_text("Filename Type Size Used Priority\n")
        boot = disk("/dev/tynboot", children=[disk("/dev/tynboot1", type="part", mountpoints=["/"])])
        self.disks = [boot, disk("/dev/tyndata")]
        self.answers = {"wipefs": (0, "", ""), "blkid": (2, "", ""), "zpool": (1, "", device.NO_POOLS + "\n")}

    def command(self, cmd):
        if cmd[0] == "lsblk":
            return 0, json.dumps({"blockdevices": self.disks}), ""
        return self.answers[cmd[0]]

    def check(self, name=NAME, **more):
        return device.check(name, **{"run": self.command, "by_id": self.tmp / "by-id", "swaps": self.tmp / "swaps",
                                     "sysfs": self.tmp / "sys", "euid": 0, **more})


class Device(Fake):
    def refused(self, why, *args, **more):
        with self.assertRaises(Exception) as caught:
            self.check(*args, **more)
        self.assertRegex(str(caught.exception), why)
        print(f"  device refused: {caught.exception}")

    def test_an_empty_disk_passes(self):
        self.assertEqual(self.check(), "/dev/tyndata")

    def test_every_doubt_refuses(self):
        self.refused("not run as root", euid=1000)
        for name in ("../tyndata", f"{NAME}-part1", ""):
            self.refused("whole disk", name)
        self.refused("approved by-id name", "nvme-Other")
        for why, change in (("mounted", {"mountpoints": ["/data"]}), ("signature", {"fstype": "ext4"}),
                            ("signature", {"pttype": "gpt"}), ("read-only", {"ro": True}),
                            ("fewer than", {"size": 10**12}), ("whole disk", {"type": "part"}),
                            ("partitions", {"children": [disk("/dev/tyndata1", type="part")]}),
                            ("mounted", {"children": [disk("/dev/tyndata1", mountpoints=["[SWAP]"])]})):
            with self.subTest(change=change):
                self.disks[1] = disk("/dev/tyndata", **change)
                self.refused(why)
        self.disks[1] = disk("/dev/tyndata")
        for program, answer in (("wipefs", (0, "0x438 ext4", "")), ("wipefs", (1, "", "")),
                                ("blkid", (0, 'TYPE="zfs_member"', "")), ("blkid", (8, "", "")),
                                ("blkid", (2, "", "permission denied")),
                                ("zpool", (0, "   pool: tank\n", "")), ("zpool", (1, "", "no module"))):
            with self.subTest(program=program, answer=answer):
                before, self.answers[program] = self.answers[program], answer
                self.refused(program)
                self.answers[program] = before
        (self.tmp / "sys" / "tyndata" / "holders" / "md0").mkdir()
        self.refused("holds the disk")
        (self.tmp / "sys" / "tyndata" / "holders" / "md0").rmdir()
        (self.tmp / "swaps").write_text("Filename\n/dev/tyndata partition 1 0 -2\n")
        self.refused("swap")

    def test_the_boot_disk_is_refused(self):
        self.disks = [disk("/dev/tyndata", mountpoints=["/"])]
        self.refused("boot disk")
        self.disks = [disk("/dev/tyndata")]
        self.refused("cannot be told")

    def test_a_missing_program_or_unknown_output_refuses(self):
        def gone(cmd):
            raise FileNotFoundError(cmd[0])

        self.refused("lsblk", run=gone)
        self.disks[1].pop("mountpoints")
        self.refused("mountpoints")


class Setup(Fake):
    ARGS = ["server", "--disk", NAME, "--listen", "10.0.0.1", "--load", "10.0.0.2"]

    def setup_with(self, check, arguments=ARGS, user=None):
        ran = []

        def run(cmd, **options):
            ran.append(cmd)
            if cmd[:2] == ["install", "-d"]:
                (self.tmp / "mnt" / "pg").mkdir(parents=True)

        with contextlib.redirect_stdout(io.StringIO()):
            host_setup.setup(host_setup.parse(arguments), run=run, check=check, mount=self.tmp / "mnt",
                             facts=self.tmp / "facts.txt", user=user)
        return ran

    def test_only_the_approved_disk_is_formatted(self):
        ran = self.setup_with(lambda name: self.check(name))
        formats = [cmd for cmd in ran if cmd[0].startswith("mkfs")]
        self.assertEqual(formats, [["mkfs.ext4", "-q", "-L", "tyn-data", f"/dev/disk/by-id/{NAME}"]])
        self.assertIn("host all all 10.0.0.2/32 trust", (self.tmp / "mnt" / "pg" / "pg_hba.conf").read_text())

    def test_a_disk_with_a_signature_is_never_touched(self):
        self.answers["blkid"] = (0, 'TYPE="ext4"', "")
        ran = []
        with self.assertRaises(device.Refused), contextlib.redirect_stdout(io.StringIO()):
            host_setup.setup(host_setup.parse(self.ARGS), run=lambda cmd, **_: ran.append(cmd),
                             check=lambda name: self.check(name))
        self.assertEqual([c for c in ran if c[0] in ("mkfs.ext4", "mount", "wipefs")], [])
        print("  setup refused: a disk with a signature, nothing formatted")

    def test_a_disk_name_and_private_addresses_are_needed(self):
        for arguments in (["server", "--listen", "10.0.0.1", "--load", "10.0.0.2"],
                          [*self.ARGS[:4], "0.0.0.0", "--load", "10.0.0.2"],
                          [*self.ARGS[:6], "8.8.8.8"]):
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()) as said:
                host_setup.parse(arguments)
            print(f"  setup refused: {said.getvalue().strip().splitlines()[-1]}")

    def test_the_load_host_formats_nothing(self):
        ran = self.setup_with(None, ["load"], user="operator")
        self.assertEqual([c for c in ran if c[0] in ("mkfs.ext4", "mount")], [])
        self.assertEqual(ran[-1], ["runuser", "-u", "operator", "--", "rustup", "toolchain", "install", "1.100.1"])


if __name__ == "__main__":
    unittest.main()
