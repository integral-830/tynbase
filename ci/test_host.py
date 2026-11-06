"""Rehearsal of the device check and the host setup with fake disks and fake commands."""
import contextlib
import io
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import tomllib
import unittest
from unittest import mock

import accept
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
    PINS = tomllib.loads((host_setup.ROOT / "versions.toml").read_text())

    def setup_with(self, arguments=ARGS, user=None, release=None, module=None, check=None, unified=True,
                   latency=" 00 00 00 00\n", dirty_bytes=4 * 2**30, txg_seconds=5):
        self.ran, self.inputs, self.fetched = [], [], []
        (self.tmp / "zfs-version").write_text((module or self.PINS["zfs"]["version"] + "-1") + "\n")
        parameters = self.tmp / "parameters"
        parameters.mkdir(exist_ok=True)
        (parameters / "zfs_dirty_data_max").write_text(f"{dirty_bytes}\n")
        (parameters / "zfs_txg_timeout").write_text(f"{txg_seconds}\n")
        if unified:
            (self.tmp / "cgroup.controllers").touch()

        def run(cmd, **options):
            self.ran.append(cmd)
            self.inputs.append(options.get("input", b"").decode())
            if cmd[:2] == ["install", "-d"]:
                pathlib.Path(cmd[-1]).mkdir(parents=True)
            if "-X" in cmd:  # initdb links the log from the data folder
                (pathlib.Path(cmd[cmd.index("-D") + 1]) / "pg_wal").symlink_to(cmd[cmd.index("-X") + 1])
            if "shared_memory_size_in_huge_pages" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout="1100\n")
            if cmd[0] == "od":
                return subprocess.CompletedProcess(cmd, 0, stdout=latency)

        def fetch(url, sha):
            self.fetched.append((url, sha))
            return self.tmp / url.rsplit("/", 1)[1]

        with contextlib.redirect_stdout(io.StringIO()) as said:
            host_setup.setup(host_setup.parse(arguments), run=run, check=check or self.check, fetch=fetch,
                             mount=self.tmp / "mnt", facts=self.tmp / "facts.txt", etc=self.tmp / "etc",
                             cache=self.tmp / "cache", wal_mount=self.tmp / "wal", release=release or self.PINS["kernel"]["release"],
                             loaded=self.tmp / "zfs-version", user=user, cgroups=self.tmp)
        return said.getvalue()

    def destructive(self):
        return [c for c in self.ran if c[0] in ("mkfs.ext4", "zpool", "zfs", "wipefs") and "get" not in c]

    def test_the_pool_is_made_on_the_approved_disk_only(self):
        with mock.patch.object(host_setup, "arc_bytes", lambda: host_setup.ARC_BYTES):
            self.setup_with()
        self.assertEqual(self.destructive(), [
            ["zpool", "create", "-o", "autotrim=off", "-O", "mountpoint=none", "tyn", f"/dev/disk/by-id/{NAME}"],
            ["zfs", "create", "-o", f"mountpoint={self.tmp / 'mnt'}", "-o", "recordsize=16K", "-o",
             "compression=lz4", "-o", "direct=disabled", "tyn/stock"],
            ["zfs", "create", "-o", "mountpoint=/mnt/tyn-seeds", "-o", "compression=lz4", "-o", "direct=disabled",
             "tyn/seeds"],
            ["zfs", "create", "-o", "mountpoint=/mnt/tyn-workers", "-o", "recordsize=16K", "-o", "compression=lz4",
             "-o", "direct=disabled", "-o", "sync=disabled", "-o", "atime=off", "tyn/workers"]])
        self.assertEqual((self.tmp / "etc" / "modprobe.d" / "tyn-zfs.conf").read_text(),
                         "options zfs zfs_arc_max=68719476736 zfs_bclone_enabled=0\n")
        facts = (self.tmp / "facts.txt").read_text()
        self.assertIn("zfs_dirty_data_max=4294967296\n", facts)
        self.assertIn("zfs_txg_timeout=5\n", facts)
        self.assertEqual(self.fetched, [(self.PINS["zfs"]["url"], self.PINS["zfs"]["sha256"])])

    def test_tunes_dirty_data_from_measured_write_rate_and_records_live_zfs_values(self):
        arguments = [*self.ARGS, "--disk-write-bytes-per-second", "1200000001", "--zfs-txg-timeout", "2"]
        self.setup_with(arguments, dirty_bytes=600_000_000, txg_seconds=2)
        modprobe = (self.tmp / "etc" / "modprobe.d" / "tyn-zfs.conf").read_text().split()
        self.assertIn("zfs_dirty_data_max=600000000", modprobe)
        self.assertIn("zfs_txg_timeout=2", modprobe)
        facts = (self.tmp / "facts.txt").read_text()
        self.assertIn("disk_write_bytes_per_second=1200000001\n", facts)
        self.assertIn("zfs_dirty_data_max=600000000\n", facts)
        self.assertIn("zfs_txg_timeout=2\n", facts)

    def test_refuses_to_format_when_the_loaded_zfs_tunables_disagree(self):
        for option, value, parameter in (("--disk-write-bytes-per-second", "1200000000", "zfs_dirty_data_max"),
                                          ("--zfs-txg-timeout", "2", "zfs_txg_timeout")):
            with self.subTest(option=option), self.assertRaisesRegex(device.Refused, parameter):
                self.setup_with([*self.ARGS, option, value])
            self.assertEqual(self.destructive(), [])

    def test_the_cache_is_half_the_memory_of_a_small_host_and_at_most_64_gib(self):
        for memory, limit in ((32 * 2**30, 16 * 2**30), (256 * 2**30, host_setup.ARC_BYTES)):
            with mock.patch.object(host_setup.os, "sysconf", {"SC_PHYS_PAGES": memory // 4096,
                                                              "SC_PAGE_SIZE": 4096}.__getitem__):
                self.assertEqual(host_setup.arc_bytes(), limit)

    def test_only_the_case_roles_log_in_without_the_password(self):
        said = self.setup_with()
        self.assertEqual((self.tmp / "mnt" / "pg" / "pg_hba.conf").read_text(),
                         "host /^tyn_oracle_ tyn_writer,tyn_other 10.0.0.2/32 trust\n"
                         "local all all scram-sha-256\n"
                         "host all all 10.0.0.2/32 scram-sha-256\n")
        kept = self.tmp / "etc" / "tyn" / "pgpassword"
        secret = kept.read_text().strip()
        self.assertGreater(len(secret), 30)
        self.assertEqual(kept.stat().st_mode & 0o777, 0o600)
        self.assertIn(f"ALTER ROLE postgres PASSWORD '{secret}';\n", self.inputs)
        shown = said + " ".join(word for cmd in self.ran for word in cmd) + (self.tmp / "facts.txt").read_text()
        self.assertNotIn(secret, shown)

    def test_the_second_server_shares_the_pool_and_the_password(self):
        arguments = ["beside", "--listen", "10.0.0.1", "--load", "10.0.0.2"]
        with self.assertRaises(device.Refused):
            self.setup_with(arguments)
        self.setup_with()
        secret = (self.tmp / "etc" / "tyn" / "pgpassword").read_text().strip()
        self.setup_with(arguments)
        data = self.tmp / "mnt" / "pg2"
        self.assertEqual(self.destructive(), [])
        self.assertEqual(self.ran[0], ["systemctl", "is-active", "--quiet", "tyn-pg-5432.service"])
        self.assertIn("port = 5433\n", (data / "postgresql.conf").read_text())
        self.assertEqual((data / "pg_hba.conf").read_text(), (self.tmp / "mnt" / "pg" / "pg_hba.conf").read_text())
        self.assertIn(f"ALTER ROLE postgres PASSWORD '{secret}';\n", self.inputs)

    def test_tuned_servers_get_the_settings_their_own_log_and_huge_pages(self):
        beside = ["beside", "--listen", "10.0.0.1", "--load", "10.0.0.2"]
        self.setup_with()
        self.assertNotIn("shared_buffers", (self.tmp / "mnt" / "pg" / "postgresql.conf").read_text())
        with self.assertRaisesRegex(device.Refused, "--tuned"):
            self.setup_with([*beside, "--tuned"])
        shutil.rmtree(self.tmp / "mnt")
        shutil.rmtree(self.tmp / "etc")
        (self.tmp / "wal").mkdir()  # the mount that `zfs create` makes on a host
        self.setup_with([*self.ARGS, "--tuned"])
        self.assertIn(["zfs", "create", "-o", f"mountpoint={self.tmp / 'wal'}", "-o", "recordsize=32K", "-o",
                       "compression=lz4", "-o", "direct=disabled", "tyn/wal"], self.ran)
        self.assertIn("postgresql.shared_buffers=2GB\n", (self.tmp / "facts.txt").read_text())
        for arguments, folder, pages in ((None, "pg", 1100), ([*beside, "--tuned"], "pg2", 2200)):
            if arguments:
                self.setup_with(arguments)
            config = (self.tmp / "mnt" / folder / "postgresql.conf").read_text()
            for name, value in host_setup.TUNED.items():
                self.assertIn(f"{name} = '{value}'\n", config)
            for kept in ("fsync", "synchronous_commit", "full_page_writes"):
                self.assertNotIn(kept, config)
            self.assertEqual((self.tmp / "etc" / "sysctl.d" / "60-tyn-huge-pages.conf").read_text(),
                             f"vm.nr_hugepages = {pages}\n")
            unit = self.tmp / "etc" / "systemd" / "system" / f"tyn-pg-{5433 if arguments else 5432}.service"
            self.assertIn(f"AssertPathIsMountPoint={self.tmp / 'wal'}\n", unit.read_text())

    def test_the_untuned_second_server_leaves_the_huge_pages_to_a_tuned_first(self):
        beside = ["beside", "--listen", "10.0.0.1", "--load", "10.0.0.2"]
        config = self.tmp / "mnt" / "pg2" / "postgresql.conf"
        for tuned in (False, True):
            with self.subTest(tuned=tuned):
                shutil.rmtree(self.tmp / "mnt", ignore_errors=True)
                shutil.rmtree(self.tmp / "etc", ignore_errors=True)
                (self.tmp / "wal").mkdir(exist_ok=True)
                self.setup_with([*self.ARGS, "--tuned"] if tuned else self.ARGS)
                self.setup_with(beside)
                self.assertEqual("huge_pages = 'off'\n" in config.read_text(), tuned)
                self.assertNotIn("shared_buffers", config.read_text())

    def test_clusters_start_in_separate_cpu_accounted_services(self):
        beside = ["beside", "--listen", "10.0.0.1", "--load", "10.0.0.2"]
        for arguments, port, folder in ((self.ARGS, 5432, "pg"), (beside, 5433, "pg2")):
            with self.subTest(port=port):
                self.setup_with(arguments)
                unit = f"tyn-pg-{port}.service"
                path = self.tmp / "etc" / "systemd" / "system" / unit
                self.assertTrue(path.is_file(), unit)
                config = path.read_text().splitlines()
                data = self.tmp / "mnt" / folder
                control = f"{host_setup.BIN}/pg_ctl -D {data}"
                for line in (f"AssertPathIsMountPoint={data.parent}", "Type=forking", "User=postgres",
                             "Group=postgres", "CPUAccounting=yes", "Restart=no",
                             f"PIDFile={data / 'postmaster.pid'}",
                             f"ExecStart={control} -l {data / 'server.log'} -w start",
                             f"ExecStop={control} -w -m fast stop", f"ExecReload={control} reload"):
                    self.assertIn(line, config)
                self.assertLess(self.ran.index(["systemctl", "daemon-reload"]),
                                self.ran.index(["systemctl", "start", unit]))
                login = ["runuser", "-u", "postgres", "--", f"{host_setup.BIN}/psql", "-XqAt", "-v",
                         "ON_ERROR_STOP=1", "-p", str(port), "-d", "postgres"]
                self.assertLess(self.ran.index(["systemctl", "start", unit]), self.ran.index(login))
                self.assertLess(self.ran.index(login), self.ran.index(["systemctl", "reload", unit]))
                self.assertFalse(any(cmd[:3] == ["runuser", "-u", "postgres"] and
                                     f"{host_setup.BIN}/pg_ctl" in cmd for cmd in self.ran))
                self.assertNotIn("[Install]", config)

    def test_missing_cgroup_v2_is_refused_before_setup(self):
        beside = ["beside", "--listen", "10.0.0.1", "--load", "10.0.0.2"]
        for arguments in (self.ARGS, beside):
            with self.subTest(role=arguments[0]), self.assertRaisesRegex(device.Refused, "cgroup v2"):
                self.setup_with(arguments, unified=False)
            self.assertEqual(self.ran, [])

    def test_a_reduced_disk_needs_the_reduced_option_and_is_marked(self):
        self.disks[1]["size"] = 937_000_000_000
        with self.assertRaises(device.Refused):
            self.setup_with()
        self.assertEqual(self.destructive(), [])
        self.setup_with([*self.ARGS, "--reduced"])
        self.assertIn(device.REDUCED_MARK, (self.tmp / "facts.txt").read_text())
        self.assertNotIn(device.REHEARSAL_MARK, (self.tmp / "facts.txt").read_text())

    def test_a_small_disk_needs_the_rehearsal_option(self):
        self.disks[1]["size"] = 20 * 2**30
        with self.assertRaises(device.Refused):
            self.setup_with()
        self.assertEqual(self.destructive(), [])
        (self.tmp / "mnt" / "pg").mkdir(parents=True, exist_ok=True)
        (self.tmp / "mnt" / "pg").rmdir()
        self.setup_with([*self.ARGS, "--rehearsal"])
        self.assertIn(device.REHEARSAL_MARK, (self.tmp / "facts.txt").read_text())
        self.assertEqual([c[0] for c in self.destructive()], ["zpool", "zfs", "zfs", "zfs"])

    def test_a_disk_with_a_signature_is_never_touched(self):
        self.answers["blkid"] = (0, 'TYPE="ext4"', "")
        with self.assertRaises(device.Refused):
            self.setup_with()
        self.assertEqual(self.destructive(), [])
        print("  setup refused: a disk with a signature, no pool made")

    def test_another_kernel_or_module_is_refused(self):
        with self.assertRaises(device.Refused):
            self.setup_with(release="6.8.0-1000-aws")
        self.assertEqual(self.ran, [])
        with self.assertRaises(device.Refused):
            self.setup_with(module="2.2.2-0ubuntu9")
        self.assertEqual(self.destructive(), [])

    def test_the_kernel_step_touches_no_disk(self):
        self.setup_with(["kernel"])
        self.assertEqual(self.destructive(), [])
        self.assertEqual([sha for _, sha in self.fetched], list(self.PINS["kernel"]["files"].values()))
        grub = (self.tmp / "etc" / "default" / "grub.d" / "99-tyn.cfg").read_text()
        self.assertIn(self.PINS["kernel"]["release"], grub)
        self.assertEqual(self.ran[-1], ["update-grub"])

    def test_a_disk_name_and_private_addresses_are_needed(self):
        for arguments in (["server", "--listen", "10.0.0.1", "--load", "10.0.0.2"],
                          [*self.ARGS[:4], "0.0.0.0", "--load", "10.0.0.2"],
                          [*self.ARGS[:6], "8.8.8.8"],
                          [*self.ARGS, "--disk-write-bytes-per-second", "1"],
                          [*self.ARGS, "--zfs-txg-timeout", "0"],
                          [*self.ARGS, "--zfs-txg-timeout", str(2**32)]):
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()) as said:
                host_setup.parse(arguments)
            print(f"  setup refused: {said.getvalue().strip().splitlines()[-1]}")

    def test_the_load_host_formats_nothing(self):
        self.setup_with(["load"], user="operator")
        self.assertEqual(self.destructive(), [])
        version = self.PINS["rust"]["version"]
        self.assertEqual(self.ran[-1], ["runuser", "-u", "operator", "--", "rustup", "toolchain", "install", version])

    def test_both_hosts_start_the_latency_holder_and_record_the_effective_value(self):
        unit = "tyn-cpu-latency.service"
        for arguments in (self.ARGS, ["load"]):
            with self.subTest(role=arguments[0]):
                self.setup_with(arguments)
                config = (self.tmp / "etc" / "systemd" / "system" / unit).read_text()
                self.assertIn("Type=notify\n", config)
                self.assertIn("WantedBy=multi-user.target\n", config)
                check = ["od", "-An", "-v", "-t", "x1", "-N4", "/dev/cpu_dma_latency"]
                self.assertLess(self.ran.index(["systemctl", "enable", "--now", unit]), self.ran.index(check))
                self.assertIn("cpu_dma_latency_us=0\n", (self.tmp / "facts.txt").read_text())

    def test_an_inactive_latency_request_refuses_setup_before_formatting(self):
        with self.assertRaisesRegex(device.Refused, "CPU latency"):
            self.setup_with(latency=" ff ff ff 7f\n")
        self.assertEqual(self.destructive(), [])

    def test_latency_holder_keeps_the_request_open_after_readiness(self):
        request = mock.MagicMock()
        request.__enter__.return_value.write.return_value = 4
        notify = mock.MagicMock()

        def still_holding():
            request.__exit__.assert_not_called()
            request.__enter__.return_value.write.assert_called_once_with(bytes(4))
            notify.__enter__.return_value.sendto.assert_called_once_with(b"READY=1", "\0notify")

        with (mock.patch("builtins.open", return_value=request),
              mock.patch("socket.socket", return_value=notify),
              mock.patch("threading.Event", return_value=mock.Mock(wait=still_holding)),
              mock.patch.dict(os.environ, {"NOTIFY_SOCKET": "@notify"})):
            exec(compile(host_setup.CPU_LATENCY_HOLDER, "cpu_latency.py", "exec"), {})


class LatencyPreflight(unittest.TestCase):
    def test_requires_a_live_zero_request_on_each_host(self):
        for local, remote, refused in (
                ((0, " 00 00 00 00\n", ""), "00000000", []),
                ((0, " 00 00 00\n", ""), "00000000", ["load"]),
                ((0, " 00 00 00 00\n", ""), "01000000", ["measured"]),
                ((1, "", ""), accept.Stop("unfinished", "device absent"), ["load", "measured"])):
            with self.subTest(local=local, remote=remote):
                run = accept.Accept()
                measured = mock.Mock(side_effect=remote) if isinstance(remote, Exception) else mock.Mock(return_value=remote)
                with mock.patch.object(run, "call", return_value=local), mock.patch.object(run, "sql", measured):
                    self.assertEqual(run.cpu_latency(),
                                     [f"the {role} host does not hold a zero CPU latency request" for role in refused])
                self.assertEqual(run.summary["cpu_dma_latency_zero"],
                                 {role: role not in refused for role in ("load", "measured")})


if __name__ == "__main__":
    unittest.main()
